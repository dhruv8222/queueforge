// Tests for the two scripts that need a valid lease: heartbeat and complete.
import { setTimeout as sleep } from 'node:timers/promises';
import { claimJob, completeJob, heartbeatJob } from '../src/lib/jobs.js';
import { collectionsHolding, enqueue, keys, queue, redis } from './helpers.js';

const DAY = 86400; // seconds

const claim = (leaseMs) => claimJob(redis, 'default', queue, leaseMs);
const complete = (job, seconds = DAY) => completeJob(redis, 'default', job, seconds);
const heartbeat = (job, leaseMs) => heartbeatJob(redis, 'default', job, leaseMs);
const record = (job) => redis.hgetall(keys.job(job.id));
const leaseExpiry = async (job) => Number(await redis.zscore(keys.active, job.id));

async function enqueueAndClaim(leaseMs) {
  await enqueue();
  return claim(leaseMs);
}

// Worker A claims a job and loses it, then worker B claims it.
// The job is put back by hand, because the reap script does not exist yet.
async function loseLease() {
  const a = await enqueueAndClaim();
  await redis.zrem(keys.active, a.id);
  await redis.hset(keys.job(a.id), 'state', 'waiting');
  await redis.zadd(keys.waiting, 0, a.id);
  return { a, b: await claim() };
}

describe('heartbeat', () => {
  test('renews the lease and changes nothing else', async () => {
    const job = await enqueueAndClaim(1000);
    const before = await record(job);

    expect(await heartbeat(job)).toBe(true);
    // The default is 30 seconds, counted from now.
    expect(await leaseExpiry(job)).toBeGreaterThanOrEqual(job.startedAt + 30_000);
    expect(await record(job)).toEqual(before);
  });

  test('is ignored from a worker that lost its lease', async () => {
    const { a, b } = await loseLease();
    const expiry = await leaseExpiry(b);

    expect(await heartbeat(a, 999_999)).toBe(false);
    expect(await leaseExpiry(b)).toBe(expiry);
  });

  test('does not bring back a completed job', async () => {
    const job = await enqueueAndClaim();
    await complete(job);

    expect(await heartbeat(job)).toBe(false);
    expect(await collectionsHolding(job.id)).toEqual(['completed']);
  });
});

describe('complete', () => {
  test('moves the job to completed and removes the token', async () => {
    const job = await enqueueAndClaim();

    expect(await complete(job)).toBe(true);
    const after = await record(job);
    expect(after.state).toBe('completed');
    expect(Number(after.finishedAt)).toBeGreaterThanOrEqual(job.startedAt);
    expect(after).not.toHaveProperty('leaseToken');
    expect(await collectionsHolding(job.id)).toEqual(['completed']);
  });

  test('the record expires at the time used as the score', async () => {
    const job = await enqueueAndClaim();
    await complete(job, 60);

    const { finishedAt } = await record(job);
    const deleteAt = Number(finishedAt) + 60_000;
    expect(Number(await redis.zscore(keys.completed, job.id))).toBe(deleteAt);
    expect(await redis.pexpiretime(keys.job(job.id))).toBe(deleteAt);
  });

  test('is ignored from a worker that lost its lease', async () => {
    const { a, b } = await loseLease();
    const before = await record(b);

    expect(await complete(a)).toBe(false);
    expect(await record(b)).toEqual(before);
    expect(await collectionsHolding(b.id)).toEqual(['active']);
    expect(await complete(b)).toBe(true); // The real owner still can.
  });

  test('a second complete is ignored', async () => {
    const job = await enqueueAndClaim();
    await complete(job);
    const before = await record(job);

    expect(await complete(job)).toBe(false);
    expect(await record(job)).toEqual(before);
  });

  test('a late worker is accepted if nobody has taken the job', async () => {
    const job = await enqueueAndClaim(1);
    await sleep(20); // The lease has now expired.

    expect(await complete(job)).toBe(true);
  });

  test('IDs of deleted records are removed by a later complete', async () => {
    const old = await enqueueAndClaim();
    await complete(old, 1);
    await sleep(1100);
    expect(await redis.exists(keys.job(old.id))).toBe(0);

    const recent = await enqueueAndClaim();
    await complete(recent);
    expect(await redis.zrange(keys.completed, 0, -1)).toEqual([recent.id]);
  });
});
