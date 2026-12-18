import { randomUUID } from 'node:crypto';
import { queueKeys, STATES } from './keys.js';

const DEFAULT_LEASE_MS = 30_000;

// Limits per call, so that one call does not block Redis for long.
const REAP_LIMIT = 100;
const PROMOTE_LIMIT = 50; // From each of delayed and failed, so 100 in total.

// Adds a job, or finds the one already created with the same idempotencyKey.
// `job` must be complete and valid: this function does not check it or fill in
// defaults. `redis` must have been through loadScripts().
export async function enqueueJob(redis, project, job) {
  const keys = queueKeys(project, job.queue);
  const id = randomUUID();
  const hasIdempotencyKey = job.idempotencyKey != null;

  const [created, hash] = await redis.enqueue(
    // KEYS
    keys.job(id),
    keys.waiting,
    keys.delayed,
    keys.idem(job.idempotencyKey ?? ''), // The script ignores it if there is none.
    // ARGV
    id,
    job.priority,
    job.delayMs,
    hasIdempotencyKey ? '1' : '0',
    keys.job(''), // The start of every job key in this queue.
    ...toHashFields(job),
  );

  return { created: created === 1, job: toJob(fromFlat(hash)) };
}

// Claims the most urgent waiting job, or returns null if there is none.
// The caller needs job.leaseToken later, to prove it still holds the job.
export async function claimJob(redis, project, queue, leaseMs = DEFAULT_LEASE_MS) {
  const keys = queueKeys(project, queue);
  const hash = await redis.claim(
    // KEYS
    keys.waiting,
    keys.active,
    // ARGV
    keys.job(''), // The start of every job key in this queue.
    randomUUID(), // The lease token.
    leaseMs,
  );
  return hash === null ? null : toJob(fromFlat(hash));
}

// Renews the lease on a claimed job. `job` is what claimJob returned.
// Returns false if this worker no longer holds the job.
export async function heartbeatJob(redis, project, job, leaseMs = DEFAULT_LEASE_MS) {
  const keys = queueKeys(project, job.queue);
  const renewed = await redis.heartbeat(
    // KEYS
    keys.job(job.id),
    keys.active,
    // ARGV
    job.id,
    job.leaseToken,
    leaseMs,
  );
  return renewed === 1;
}

// Marks a claimed job as completed. `job` is what claimJob returned.
// Returns false, and changes nothing, if this worker no longer holds the job.
export async function completeJob(redis, project, job, retentionSeconds) {
  const keys = queueKeys(project, job.queue);
  const completed = await redis.complete(
    // KEYS
    keys.job(job.id),
    keys.active,
    keys.completed,
    // ARGV
    job.id,
    job.leaseToken,
    retentionSeconds,
  );
  return completed === 1;
}

// Records a lost attempt. `job` is what claimJob returned. Returns the new
// state, "failed" or "dead", or null if this worker no longer holds the job.
// errorMessage is stored, so it must not contain secrets.
// Tests pass their own `random` to make jitter predictable.
export async function failJob(redis, project, job, errorMessage, random = Math.random) {
  const keys = queueKeys(project, job.queue);
  return redis.fail(
    // KEYS
    keys.job(job.id),
    keys.active,
    keys.failed,
    keys.dead,
    // ARGV
    job.id,
    job.leaseToken,
    errorMessage,
    random(),
  );
}

// Recovers jobs whose lease has expired. Returns how many were moved.
export async function reapJobs(redis, project, queue, random = Math.random) {
  const keys = queueKeys(project, queue);
  return redis.reap(
    // KEYS
    keys.active,
    keys.failed,
    keys.dead,
    // ARGV
    keys.job(''), // The start of every job key in this queue.
    'Lease expired',
    // One each, so jobs reaped together do not all retry together.
    ...Array.from({ length: REAP_LIMIT }, () => random()),
  );
}

// Moves due delayed and failed jobs to waiting. Returns how many were moved.
export async function promoteJobs(redis, project, queue) {
  const keys = queueKeys(project, queue);
  return redis.promote(
    // KEYS
    keys.waiting,
    keys.delayed,
    keys.failed,
    // ARGV
    keys.job(''), // The start of every job key in this queue.
    PROMOTE_LIMIT,
  );
}

// Gives a dead job a new set of attempts. Returns { status, job }, where status
// is "retried", "not_found" or "not_dead". job is null unless it was retried.
export async function retryJob(redis, project, queue, id) {
  const keys = queueKeys(project, queue);
  const [status, hash] = await redis.retry(keys.job(id), keys.dead, keys.waiting, id);
  return { status, job: hash ? toJob(fromFlat(hash)) : null };
}

// The three functions below only read, so they do not need a script.

// Returns one job, or null if it does not exist.
export async function getJob(redis, project, queue, id) {
  const hash = await redis.hgetall(queueKeys(project, queue).job(id));
  return hash.id === undefined ? null : toJob(hash); // A missing hash is {}.
}

// Lists jobs in one state. Finished jobs come newest first, and the others in
// the order they are due.
export async function listJobs(redis, project, queue, { state, limit, offset }) {
  const keys = queueKeys(project, queue);
  const min = state === 'completed' ? await notExpired(redis) : '-inf';
  const page = ['LIMIT', offset, limit];

  const ids = state === 'completed' || state === 'dead'
    ? await redis.zrevrangebyscore(keys[state], '+inf', min, ...page)
    : await redis.zrangebyscore(keys[state], min, '+inf', ...page);

  const jobs = await Promise.all(ids.map((id) => getJob(redis, project, queue, id)));
  // A job can move on or be deleted after its ID was read, so leave those out.
  // A page can therefore hold slightly fewer jobs than the limit.
  return jobs.filter((job) => job?.state === state);
}

// Returns the number of jobs in each state, such as { waiting: 3, ... }.
export async function countJobs(redis, project, queue) {
  const keys = queueKeys(project, queue);
  const min = await notExpired(redis);

  // MULTI takes all the counts at one moment, so a moving job is counted once.
  const multi = redis.multi();
  for (const state of STATES) {
    multi.zcount(keys[state], state === 'completed' ? min : '-inf', '+inf');
  }
  const replies = await multi.exec(); // [[error, count], ...]

  return Object.fromEntries(STATES.map((state, i) => {
    const [error, count] = replies[i];
    if (error) throw error;
    return [state, count];
  }));
}

// completed is scored by deletion time, and can still hold IDs of records that
// are gone. This is the lowest score to accept: "(" means "greater than".
async function notExpired(redis) {
  const [seconds, micros] = await redis.time();
  return `(${Number(seconds) * 1000 + Math.floor(Number(micros) / 1000)}`;
}

// The fields the script only stores. It sets id, priority, state and the
// timestamps itself. delayMs is not stored, because runAt replaces it.
function toHashFields(job) {
  const fields = [
    'queue', job.queue,
    'type', job.type,
    'payload', JSON.stringify(job.payload),
    'maxAttempts', job.maxAttempts,
    'backoffMs', job.backoffMs,
    'jitter', String(job.jitter),
    'timeoutMs', job.timeoutMs,
    'attemptsMade', 0,
  ];
  // Null fields are left out of the hash.
  if (job.idempotencyKey != null) fields.push('idempotencyKey', job.idempotencyKey);
  return fields;
}

// Scripts return a hash as [name, value, name, value, ...].
function fromFlat(flat) {
  const hash = {};
  for (let i = 0; i < flat.length; i += 2) hash[flat[i]] = flat[i + 1];
  return hash;
}

// Redis stores only strings. This turns a hash back into a job with proper
// types, and null for missing fields.
function toJob(hash) {
  const numberOrNull = (text) => (text === undefined ? null : Number(text));

  return {
    id: hash.id,
    queue: hash.queue,
    type: hash.type,
    payload: JSON.parse(hash.payload),
    priority: Number(hash.priority),
    maxAttempts: Number(hash.maxAttempts),
    backoffMs: Number(hash.backoffMs),
    jitter: hash.jitter === 'true',
    timeoutMs: Number(hash.timeoutMs),
    idempotencyKey: hash.idempotencyKey ?? null,
    state: hash.state,
    attemptsMade: Number(hash.attemptsMade),
    createdAt: Number(hash.createdAt),
    runAt: Number(hash.runAt),
    startedAt: numberOrNull(hash.startedAt),
    finishedAt: numberOrNull(hash.finishedAt),
    lastError: hash.lastError ?? null,
    leaseToken: hash.leaseToken ?? null,
  };
}
