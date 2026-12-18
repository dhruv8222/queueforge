import { jest } from '@jest/globals';
import { setTimeout as sleep } from 'node:timers/promises';
import { reapJobs } from '../src/lib/jobs.js';
import { runJob } from '../src/worker/run-job.js';
import { startWorker } from '../src/worker/worker.js';
import { claim, collectionsHolding, enqueue, keys, queue, record, redis } from './helpers.js';

let logs;
beforeEach(() => {
  logs = [];
  const capture = (text) => logs.push(text);
  jest.spyOn(console, 'log').mockImplementation(capture);
  jest.spyOn(console, 'error').mockImplementation(capture);
});
afterEach(() => jest.restoreAllMocks());

const run = (job, handler, options = {}) =>
  runJob(options.redis ?? redis, 'default', job, {
    handlers: { 'send-email': handler },
    retentionSeconds: 60,
    random: () => 0,
    leaseMs: 30_000,
    heartbeatMs: 10_000,
    ...options,
  });

async function enqueueAndClaim(overrides, leaseMs) {
  await enqueue(overrides);
  return claim(leaseMs);
}

// The real client, but the named commands fail as if Redis were unreachable.
function brokenRedis(...names) {
  return new Proxy(redis, {
    get(target, name) {
      if (names.includes(name)) return async () => { throw new Error('connection lost'); };
      const value = target[name];
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

// Runs a worker with short waits during `during`, and always stops it.
async function withWorker(handler, during, options = {}) {
  const stop = startWorker({
    redis,
    project: 'default',
    queue,
    handlers: { 'send-email': handler },
    retentionSeconds: 60,
    idleMs: 10,
    maintenanceMs: 10,
    ...options,
  });
  try {
    await during(stop);
  } finally {
    await stop();
  }
}

async function waitFor(check) {
  const deadline = Date.now() + 3000;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error(`Gave up waiting for: ${check}`);
    await sleep(10);
  }
}

const hasState = (job, state) => async () => (await record(job)).state === state;

describe('runJob', () => {
  test('completes the job when the handler finishes', async () => {
    const job = await enqueueAndClaim();
    const handler = jest.fn();
    await run(job, handler);

    expect(handler).toHaveBeenCalledWith(job, { signal: expect.any(AbortSignal) });
    expect(await collectionsHolding(job.id)).toEqual(['completed']);
  });

  test.each([
    ['throws later', async () => { throw new Error('boom'); }, 'boom'],
    ['throws immediately', () => { throw new Error('boom'); }, 'boom'],
    ['throws something that is not an Error', () => { throw null; }, 'null'],
  ])('fails the job when the handler %s', async (_, handler, lastError) => {
    const job = await enqueueAndClaim();
    await run(job, handler);

    expect(await record(job)).toMatchObject({ state: 'failed', lastError });
  });

  test.each(['unknown', 'constructor'])('fails a job of type "%s", which has no handler', async (type) => {
    const job = await enqueueAndClaim({ type });
    await run(job, () => {});

    expect(await record(job)).toMatchObject({ state: 'failed', lastError: 'No handler for this job type' });
  });

  test.each([[2, 'failed'], [1, 'dead']])('a timeout with maxAttempts %i leads to %s', async (maxAttempts, state) => {
    const job = await enqueueAndClaim({ timeoutMs: 50, maxAttempts });
    let signal;
    await run(job, (_, context) => {
      signal = context.signal;
      return sleep(5000, undefined, { signal }); // Obeys the signal.
    });

    expect(signal.aborted).toBe(true);
    expect(await record(job)).toMatchObject({ state, lastError: 'Timed out after 50 ms' });
  });

  test('ignores a handler that finishes after its timeout', async () => {
    const job = await enqueueAndClaim({ timeoutMs: 50 });
    let finished = false;
    await run(job, async () => {
      await sleep(100); // Ignores the signal.
      finished = true;
    });
    const before = await record(job);
    await waitFor(() => finished);
    await sleep(20);

    expect(before.state).toBe('failed');
    expect(await record(job)).toEqual(before);
  });

  test('heartbeats keep the lease while the handler runs', async () => {
    const job = await enqueueAndClaim({}, 150);
    let reaped = 0;
    await run(job, async () => {
      for (let i = 0; i < 5; i++) { // 500 ms, much longer than the lease.
        await sleep(100);
        reaped += await reapJobs(redis, 'default', queue);
      }
    }, { leaseMs: 150, heartbeatMs: 30 });

    expect(reaped).toBe(0);
    expect((await record(job)).state).toBe('completed');
  });

  test('if a timeout cannot be reported, the lease expires and reap recovers the job', async () => {
    const job = await enqueueAndClaim({ timeoutMs: 50 }, 150);
    await run(job, () => sleep(400), { redis: brokenRedis('fail'), leaseMs: 150, heartbeatMs: 20 });
    expect((await record(job)).state).toBe('active');

    await sleep(200); // The handler is still running, but the heartbeat is not.
    expect(await reapJobs(redis, 'default', queue)).toBe(1);
    expect((await record(job)).state).toBe('failed');
    await sleep(200); // Let the handler finish before the test ends.
  });

  test('a success that cannot be reported is not recorded as a failure', async () => {
    const job = await enqueueAndClaim();
    await run(job, () => {}, { redis: brokenRedis('complete') });

    expect(await record(job)).toMatchObject({ state: 'active', leaseToken: job.leaseToken });
  });

  test('never logs payloads or error messages', async () => {
    const job = await enqueueAndClaim({ payload: { password: 'hunter2' } });
    await run(job, () => { throw new Error('bad password hunter2'); });

    expect(logs).toHaveLength(1);
    expect(logs.join()).not.toContain('hunter2');
  });
});

describe('startWorker', () => {
  test('retries a failed job until it succeeds', async () => {
    const { job } = await enqueue({ backoffMs: 1 });
    const attempts = [];
    await withWorker((current) => {
      attempts.push(current.attemptsMade);
      if (current.attemptsMade < 3) throw new Error('not yet');
    }, () => waitFor(hasState(job, 'completed')));

    expect(attempts).toEqual([1, 2, 3]);
  });

  test('recovers a job from a crashed worker', async () => {
    const job = await enqueueAndClaim({ backoffMs: 1 }, 1); // Claimed, then abandoned.
    await withWorker(() => {}, () => waitFor(hasState(job, 'completed')));

    expect((await record(job)).attemptsMade).toBe('2');
  });

  test('runs one job at a time', async () => {
    for (let i = 0; i < 5; i++) await enqueue();
    let running = 0;
    let most = 0;
    await withWorker(async () => {
      most = Math.max(most, ++running);
      await sleep(10);
      running--;
    }, () => waitFor(async () => (await redis.zcard(keys.completed)) === 5));

    expect(most).toBe(1);
  });

  test('stop waits for the current job and claims no more', async () => {
    await enqueue();
    await enqueue();
    let started = 0;
    await withWorker(async () => {
      started++;
      await sleep(100);
    }, async (stop) => {
      await waitFor(() => started === 1);
      await stop();
      expect(await redis.zcard(keys.completed)).toBe(1);
      expect(await redis.zcard(keys.waiting)).toBe(1);
    });
  });

  test('stop does not wait for an idle pause to end', async () => {
    await withWorker(() => {}, async (stop) => {
      await sleep(50);
      const before = Date.now();
      await stop();
      expect(Date.now() - before).toBeLessThan(1000);
    }, { idleMs: 60_000, maintenanceMs: 60_000 });
  });

  test('keeps going after Redis errors', async () => {
    const { job } = await enqueue();
    let failures = 0;
    const flaky = new Proxy(redis, {
      get(target, name) {
        if (['claim', 'promote', 'reap'].includes(name) && failures < 6) {
          return async () => { failures++; throw new Error('connection lost'); };
        }
        const value = target[name];
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    await withWorker(() => {}, () => waitFor(hasState(job, 'completed')), { redis: flaky });

    expect(failures).toBe(6);
  });
});
