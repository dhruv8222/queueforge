import { setTimeout as sleep } from 'node:timers/promises';
import { claimJob } from '../src/lib/jobs.js';
import { collectionsHolding, connect, enqueue, jobCount, keys, queue, redis } from './helpers.js';

const claim = (client = redis, leaseMs = undefined) => claimJob(client, 'default', queue, leaseMs);

test('claiming moves a job to active and starts an attempt', async () => {
  const { job: before } = await enqueue();
  const job = await claim();

  expect(job).toEqual({
    ...before,
    state: 'active',
    attemptsMade: 1,
    startedAt: expect.any(Number),
    leaseToken: expect.stringMatching(/^[0-9a-f-]{36}$/),
  });
  expect(job.startedAt).toBeGreaterThanOrEqual(before.createdAt);
  expect(await collectionsHolding(job.id)).toEqual(['active']);
});

test('the lease lasts 30 seconds unless told otherwise', async () => {
  await enqueue();
  await enqueue();
  const normal = await claim();
  const short = await claim(redis, 500);

  expect(Number(await redis.zscore(keys.active, normal.id))).toBe(normal.startedAt + 30_000);
  expect(Number(await redis.zscore(keys.active, short.id))).toBe(short.startedAt + 500);
});

test('an empty queue returns null', async () => {
  expect(await claim()).toBeNull();
});

test('a delayed job is not claimed', async () => {
  const { job } = await enqueue({ delayMs: 60_000 });

  expect(await claim()).toBeNull();
  expect(await collectionsHolding(job.id)).toEqual(['delayed']);
});

test('urgent jobs come first, then the earliest due', async () => {
  const ids = {};
  for (const [name, priority] of [['normal1', 5], ['normal2', 5], ['low', 9], ['urgent', 0]]) {
    ids[name] = (await enqueue({ priority })).job.id;
    await sleep(3); // Jobs due in the same millisecond have no guaranteed order.
  }

  const claimed = [];
  for (let i = 0; i < 4; i++) claimed.push((await claim()).id);

  expect(claimed).toEqual([ids.urgent, ids.normal1, ids.normal2, ids.low]);
});

test('10 competing connections claim each of 100 jobs exactly once', async () => {
  const added = await Promise.all(Array.from({ length: 100 }, () => enqueue()));
  const connections = Array.from({ length: 10 }, connect);

  // 120 claims for 100 jobs, so 20 must find nothing.
  const results = await Promise.all(Array.from({ length: 120 }, (_, i) => claim(connections[i % 10])));
  const claimed = results.filter((job) => job !== null);

  expect(claimed.map((job) => job.id).sort()).toEqual(added.map(({ job }) => job.id).sort());
  expect(claimed.every((job) => job.attemptsMade === 1)).toBe(true);
  expect(new Set(claimed.map((job) => job.leaseToken)).size).toBe(100);
  expect(await redis.zcard(keys.waiting)).toBe(0);
  expect(await redis.zcard(keys.active)).toBe(100);
});

test('leftover IDs are dropped and the next real job is claimed', async () => {
  // Scores 0 and 1 put both leftovers ahead of the real job.
  await redis.zadd(keys.waiting, 0, 'no-record', 1, 'wrong-state');
  await redis.hset(keys.job('wrong-state'), 'state', 'completed');
  const { job } = await enqueue();

  expect((await claim()).id).toBe(job.id);
  expect(await redis.zcard(keys.waiting)).toBe(0);
  expect(await redis.zrange(keys.active, 0, -1)).toEqual([job.id]);
  expect(await redis.hgetall(keys.job('wrong-state'))).toEqual({ state: 'completed' });
  expect(await jobCount()).toBe(2); // No record was created for "no-record".
});
