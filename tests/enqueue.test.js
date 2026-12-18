import { setTimeout as sleep } from 'node:timers/promises';
import { collectionsHolding, connect, enqueue, jobCount, keys, newQueue, queue, redis } from './helpers.js';

const HOUR = 3_600_000;

test('a job without a delay goes to waiting, with every field set', async () => {
  const { created, job } = await enqueue({ priority: 2, jitter: true });

  expect(created).toBe(true);
  expect(job).toEqual({
    id: expect.stringMatching(/^[0-9a-f-]{36}$/),
    queue,
    type: 'send-email',
    payload: { userId: 42 },
    priority: 2,
    maxAttempts: 3,
    backoffMs: 1000,
    jitter: true,
    timeoutMs: 60000,
    idempotencyKey: null,
    state: 'waiting',
    attemptsMade: 0,
    createdAt: expect.any(Number),
    runAt: job.createdAt,
    startedAt: null,
    finishedAt: null,
    lastError: null,
    leaseToken: null,
  });
  expect(Math.abs(job.createdAt - Date.now())).toBeLessThan(HOUR); // Milliseconds, not seconds.
  expect(await collectionsHolding(job.id)).toEqual(['waiting']);
  expect(Number(await redis.zscore(keys.waiting, job.id))).toBe(2 * 10 ** 13 + job.runAt);
});

test('a job with a delay goes to delayed, scored by when it should run', async () => {
  const { job } = await enqueue({ delayMs: HOUR });

  expect(job.state).toBe('delayed');
  expect(job.runAt).toBe(job.createdAt + HOUR);
  expect(await collectionsHolding(job.id)).toEqual(['delayed']);
  expect(Number(await redis.zscore(keys.delayed, job.id))).toBe(job.runAt);
});

test('null fields and delayMs are left out of the hash', async () => {
  const { job } = await enqueue();
  const names = await redis.hkeys(keys.job(job.id));

  for (const name of ['idempotencyKey', 'startedAt', 'finishedAt', 'lastError', 'leaseToken', 'delayMs']) {
    expect(names).not.toContain(name);
  }
});

test('an urgent job is placed ahead of earlier, less urgent ones', async () => {
  const normal = await enqueue({ priority: 5 });
  const low = await enqueue({ priority: 9 });
  const urgent = await enqueue({ priority: 0 });

  expect(await redis.zrange(keys.waiting, 0, -1)).toEqual([urgent.job.id, normal.job.id, low.job.id]);
});

test('jobs without an idempotency key are never treated as repeats', async () => {
  const first = await enqueue();
  const second = await enqueue();

  expect([first.created, second.created]).toEqual([true, true]);
  expect(await jobCount()).toBe(2);
});

test('a repeated key returns the original job, even if the body differs', async () => {
  const first = await enqueue({ idempotencyKey: 'k' });
  const second = await enqueue({ idempotencyKey: 'k', type: 'other', priority: 0, delayMs: HOUR });

  expect(first.created).toBe(true);
  expect(second).toEqual({ created: false, job: first.job });
  expect(await jobCount()).toBe(1);
  expect(await collectionsHolding(first.job.id)).toEqual(['waiting']);
  expect(await redis.zcard(keys.delayed)).toBe(0);
});

test('the same key sent 50 times at once creates one job', async () => {
  // Several connections, so the requests really do compete.
  const connections = Array.from({ length: 5 }, connect);
  const results = await Promise.all(
    Array.from({ length: 50 }, (_, i) => enqueue({ idempotencyKey: 'k' }, connections[i % 5])),
  );

  expect(results.filter((result) => result.created)).toHaveLength(1);
  expect(new Set(results.map((result) => result.job.id)).size).toBe(1);
  expect(await jobCount()).toBe(1);
  expect(await redis.zcard(keys.waiting)).toBe(1);
});

test('the same key in two queues creates two jobs', async () => {
  const first = await enqueue({ idempotencyKey: 'k' });
  const second = await enqueue({ idempotencyKey: 'k', queue: newQueue() });

  expect([first.created, second.created]).toEqual([true, true]);
  expect(second.job.id).not.toBe(first.job.id);
});

test('a key lasts 24 hours, and a repeat does not extend it', async () => {
  await enqueue({ idempotencyKey: 'k' });
  const ttl = await redis.ttl(keys.idem('k'));
  expect(ttl).toBeGreaterThan(86400 - 60);
  expect(ttl).toBeLessThanOrEqual(86400);

  await redis.expire(keys.idem('k'), 100);
  await enqueue({ idempotencyKey: 'k' });
  expect(await redis.ttl(keys.idem('k'))).toBeLessThanOrEqual(100);
});

test('a key can be used again after it expires', async () => {
  const first = await enqueue({ idempotencyKey: 'k' });
  await redis.pexpire(keys.idem('k'), 1); // Do not wait 24 hours.
  await sleep(20);
  const second = await enqueue({ idempotencyKey: 'k' });

  expect(second.created).toBe(true);
  expect(second.job.id).not.toBe(first.job.id);
});

test('a key whose job was deleted creates a new job and points to it', async () => {
  const first = await enqueue({ idempotencyKey: 'k' });
  await redis.del(keys.job(first.job.id));
  const second = await enqueue({ idempotencyKey: 'k' });
  const third = await enqueue({ idempotencyKey: 'k' });

  expect(second.created).toBe(true);
  expect(second.job.id).not.toBe(first.job.id);
  expect(third).toEqual({ created: false, job: second.job });
});
