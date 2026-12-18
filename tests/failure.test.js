// Tests for the failure path: fail, reap, promote and retry.
import { setTimeout as sleep } from 'node:timers/promises';
import { failJob, promoteJobs, reapJobs, retryJob } from '../src/lib/jobs.js';
import {
  claim, collectionsHolding, connect, enqueue, jobCount, keys, loseLease, queue, record, redis,
} from './helpers.js';

const HOUR = 3_600_000;

const fail = (job, random) => failJob(redis, 'default', job, 'boom', random);
const reap = (random, client = redis) => reapJobs(client, 'default', queue, random);
const promote = (client = redis) => promoteJobs(client, 'default', queue);
const retry = (id) => retryJob(redis, 'default', queue, id);

async function redisNow() {
  const [seconds, micros] = await redis.time();
  return Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
}

// Enqueues and claims `count` jobs whose leases have already expired.
async function expiredJobs(count, overrides) {
  await Promise.all(Array.from({ length: count }, () => enqueue(overrides)));
  const jobs = await Promise.all(Array.from({ length: count }, () => claim(1)));
  await sleep(20);
  return jobs;
}

async function deadJob(overrides) {
  await enqueue({ maxAttempts: 1, ...overrides });
  const job = await claim();
  await fail(job);
  return job;
}

// fail.lua and reap.lua each contain the retry rule, so both must pass these.
const waysToLose = [
  { script: 'fail', error: 'boom', lose: async (job, random) => fail(job, random) },
  {
    script: 'reap',
    error: 'Lease expired',
    lose: async (job, random) => {
      await redis.zadd(keys.active, 1, job.id); // The lease expired long ago.
      await reap(random);
    },
  },
];

describe.each(waysToLose)('an attempt lost through $script', ({ error, lose }) => {
  test('goes to failed if attempts remain', async () => {
    await enqueue({ maxAttempts: 2 });
    const job = await claim();
    await lose(job);

    const after = await record(job);
    expect(after).toMatchObject({ state: 'failed', lastError: error, attemptsMade: '1' });
    expect(after).not.toHaveProperty('leaseToken');
    expect(after).not.toHaveProperty('finishedAt');
    expect(await collectionsHolding(job.id)).toEqual(['failed']);
    expect(await redis.zscore(keys.failed, job.id)).toBe(after.runAt);
  });

  test('goes to dead on the last attempt', async () => {
    await enqueue({ maxAttempts: 1 });
    const job = await claim();
    await lose(job);

    const after = await record(job);
    expect(after).toMatchObject({ state: 'dead', lastError: error, finishedAt: expect.any(String) });
    expect(after).not.toHaveProperty('leaseToken');
    expect(await collectionsHolding(job.id)).toEqual(['dead']);
    expect(await redis.zscore(keys.dead, job.id)).toBe(after.finishedAt);
    expect(await redis.ttl(keys.job(job.id))).toBe(-1); // Kept until retried.
  });

  test.each([
    { attempt: 1, jitter: false, r: 0, pause: 60_000 },
    { attempt: 2, jitter: false, r: 0, pause: 120_000 },
    { attempt: 4, jitter: false, r: 0.9, pause: 480_000 }, // r is ignored.
    { attempt: 50, jitter: false, r: 0, pause: HOUR }, // Capped.
    { attempt: 1, jitter: true, r: 0, pause: 30_000 }, // Exactly half.
    { attempt: 1, jitter: true, r: 0.5, pause: 45_000 },
    { attempt: 50, jitter: true, r: 0, pause: HOUR / 2 }, // Capped, then halved.
  ])('attempt $attempt, jitter $jitter, r $r: pauses $pause ms', async ({ attempt, jitter, r, pause }) => {
    await enqueue({ backoffMs: 60_000, maxAttempts: 100, jitter });
    const job = await claim();
    await redis.hset(keys.job(job.id), 'attemptsMade', attempt);

    // The script's exact "now" is not stored, but it lies between these two.
    const before = await redisNow();
    await lose(job, () => r);
    const after = await redisNow();

    const runAt = Number((await record(job)).runAt);
    expect(runAt).toBeGreaterThanOrEqual(before + pause);
    expect(runAt).toBeLessThanOrEqual(after + pause);
  });
});

describe('fail', () => {
  test('returns the new state', async () => {
    await enqueue({ maxAttempts: 1, priority: 0 });
    await enqueue({ maxAttempts: 2 });

    expect(await fail(await claim())).toBe('dead');
    expect(await fail(await claim())).toBe('failed');
  });

  test('is ignored from a worker that lost its lease', async () => {
    const { a, b } = await loseLease();
    const before = await record(b);

    expect(await fail(a)).toBeNull();
    expect(await record(b)).toEqual(before);
    expect(await collectionsHolding(b.id)).toEqual(['active']);
  });
});

describe('reap', () => {
  test('leaves a job with a healthy lease alone', async () => {
    await enqueue();
    const job = await claim();

    expect(await reap()).toBe(0);
    expect(await collectionsHolding(job.id)).toEqual(['active']);
  });

  test('gives each job its own random number', async () => {
    const jobs = await expiredJobs(3, { backoffMs: 60_000, jitter: true });
    const numbers = [0, 0.5, 0.75];
    let calls = 0;
    const before = await redisNow();
    await reap(() => numbers[calls++ % 3]);

    const runAts = await Promise.all(jobs.map(async (job) => Number((await record(job)).runAt)));
    const pauses = runAts.map((runAt) => runAt - before).sort((x, y) => x - y);
    [30_000, 45_000, 52_500].forEach((pause, i) => {
      expect(pauses[i]).toBeGreaterThanOrEqual(pause);
      expect(pauses[i]).toBeLessThan(pause + 1000);
    });
  });

  test('handles at most 100 jobs per call', async () => {
    await expiredJobs(130);

    expect(await reap()).toBe(100);
    expect(await reap()).toBe(30);
    expect(await redis.zcard(keys.failed)).toBe(130);
  });

  test('several workers reaping at once move each job once', async () => {
    await expiredJobs(60);
    const connections = Array.from({ length: 5 }, connect);
    const counts = await Promise.all(connections.map((client) => reap(undefined, client)));

    expect(counts.reduce((sum, n) => sum + n)).toBe(60);
    expect(await redis.zcard(keys.active)).toBe(0);
    expect(await redis.zcard(keys.failed)).toBe(60);
  });

  test('removes leftover IDs without creating a record', async () => {
    await redis.zadd(keys.active, 1, 'no-record');

    expect(await reap()).toBe(0);
    expect(await redis.zcard(keys.active)).toBe(0);
    expect(await jobCount()).toBe(0);
  });

  test('a job that always crashes its worker ends up dead', async () => {
    const { job } = await enqueue({ maxAttempts: 3, backoffMs: 1 });
    for (let attempt = 1; attempt <= 3; attempt++) {
      expect((await claim(1)).attemptsMade).toBe(attempt);
      await sleep(20);
      await reap();
      await sleep(20);
      await promote();
    }

    expect(await claim()).toBeNull();
    expect(await collectionsHolding(job.id)).toEqual(['dead']);
  });
});

describe('promote', () => {
  test('moves due delayed and failed jobs, keeping priority and runAt', async () => {
    const { job: delayed } = await enqueue({ delayMs: 1, priority: 2 });
    await enqueue({ backoffMs: 1, priority: 7 });
    const failed = await claim();
    await fail(failed);
    await sleep(20);

    expect(await promote()).toBe(2);
    for (const { id, priority } of [delayed, failed]) {
      const { state, runAt } = await record({ id });
      expect(state).toBe('waiting');
      expect(await collectionsHolding(id)).toEqual(['waiting']);
      expect(Number(await redis.zscore(keys.waiting, id))).toBe(priority * 10 ** 13 + Number(runAt));
    }
  });

  test('leaves jobs that are not due', async () => {
    const { job: delayed } = await enqueue({ delayMs: HOUR });
    await enqueue({ backoffMs: HOUR });
    const failed = await claim();
    await fail(failed);

    expect(await promote()).toBe(0);
    expect(await collectionsHolding(delayed.id)).toEqual(['delayed']);
    expect(await collectionsHolding(failed.id)).toEqual(['failed']);
  });

  test('a retried job goes behind same-priority jobs that were already due', async () => {
    await enqueue({ backoffMs: 20 });
    const retried = await claim();
    const { job: newer } = await enqueue();
    await fail(retried);
    await sleep(50);
    await promote();

    expect((await claim()).id).toBe(newer.id);
    expect((await claim()).id).toBe(retried.id);
  });

  test('takes at most 50 from each, so neither holds up the other', async () => {
    await Promise.all(Array.from({ length: 60 }, () => enqueue({ backoffMs: 1 })));
    await Promise.all(Array.from({ length: 60 }, async () => fail(await claim())));
    await Promise.all(Array.from({ length: 60 }, () => enqueue({ delayMs: 1 })));
    await sleep(20);

    expect(await promote()).toBe(100);
    expect(await redis.zcard(keys.delayed)).toBe(10);
    expect(await redis.zcard(keys.failed)).toBe(10);
  });

  test('several workers promoting at once move each job once', async () => {
    await Promise.all(Array.from({ length: 40 }, () => enqueue({ delayMs: 1 })));
    await sleep(20);
    const connections = Array.from({ length: 5 }, connect);
    const counts = await Promise.all(connections.map((client) => promote(client)));

    expect(counts.reduce((sum, n) => sum + n)).toBe(40);
    expect(await redis.zcard(keys.waiting)).toBe(40);
    expect(await redis.zcard(keys.delayed)).toBe(0);
  });

  test('removes leftover IDs without creating a record', async () => {
    await redis.zadd(keys.delayed, 1, 'no-record');

    expect(await promote()).toBe(0);
    expect(await redis.zcard(keys.delayed)).toBe(0);
    expect(await jobCount()).toBe(0);
  });
});

describe('retry', () => {
  test('gives a dead job a full set of attempts', async () => {
    const dead = await deadJob({ priority: 2 });
    const before = await redisNow();
    const { status, job } = await retry(dead.id);

    expect(status).toBe('retried');
    expect(job).toMatchObject({
      id: dead.id, state: 'waiting', attemptsMade: 0, finishedAt: null, lastError: 'boom',
    });
    expect(job.runAt).toBeGreaterThanOrEqual(before);
    expect(await collectionsHolding(dead.id)).toEqual(['waiting']);
    expect(Number(await redis.zscore(keys.waiting, dead.id))).toBe(2 * 10 ** 13 + job.runAt);
    expect((await claim()).attemptsMade).toBe(1);
  });

  test('leaves a job that is not dead unchanged', async () => {
    const { job } = await enqueue();
    const before = await record(job);

    expect(await retry(job.id)).toEqual({ status: 'not_dead', job: null });
    expect(await record(job)).toEqual(before);
  });

  test('reports an unknown job', async () => {
    expect(await retry('missing')).toEqual({ status: 'not_found', job: null });
    expect(await jobCount()).toBe(0);
  });

  test('two retries at once only count once', async () => {
    const dead = await deadJob();
    const results = await Promise.all([retry(dead.id), retry(dead.id)]);

    expect(results.map((result) => result.status).sort()).toEqual(['not_dead', 'retried']);
    expect(await redis.zcard(keys.waiting)).toBe(1);
  });
});
