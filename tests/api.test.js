import { jest } from '@jest/globals';
import { setTimeout as sleep } from 'node:timers/promises';
import { createApp } from '../src/api/app.js';
import { completeJob, failJob } from '../src/lib/jobs.js';
import { createRedisClient, FAIL_FAST } from '../src/lib/redis.js';
import { loadScripts } from '../src/lib/scripts.js';
import { claim, connect, enqueue, jobCount, keys, newQueue, queue, redis } from './helpers.js';

const servers = [];
let api;

// Port 0 asks the system for any free port.
async function serve(client) {
  const server = createApp(client).listen(0, '127.0.0.1');
  servers.push(server);
  await new Promise((resolve) => server.once('listening', resolve));
  return `http://127.0.0.1:${server.address().port}`;
}

beforeAll(async () => {
  api = await serve(connect());
});
afterAll(() => servers.forEach((server) => server.close()));
afterEach(() => jest.restoreAllMocks());

async function request(method, path, body, base = api) {
  const response = await fetch(base + path, {
    method,
    headers: body === undefined ? {} : { 'Content-Type': 'application/json' },
    body: typeof body === 'string' ? body : JSON.stringify(body),
  });
  return { status: response.status, body: await response.json() };
}

const add = (body, name = queue) => request('POST', `/queues/${name}/jobs`, body);
const get = (path) => request('GET', `/queues/${queue}${path}`);
const error = (status, code) => ({ status, body: { error: { code, message: expect.any(String) } } });

async function deadJob() {
  await enqueue({ maxAttempts: 1 });
  const job = await claim();
  await failJob(redis, 'default', job, 'boom');
  return job;
}

describe('adding a job', () => {
  test('only type is required, and the defaults match the design', async () => {
    const { status, body } = await add({ type: 'send-email' });

    expect(status).toBe(201);
    expect(body).toEqual({
      id: expect.any(String),
      queue,
      type: 'send-email',
      payload: {},
      priority: 5,
      maxAttempts: 3,
      backoffMs: 1000,
      jitter: false,
      timeoutMs: 60000,
      idempotencyKey: null,
      state: 'waiting',
      attemptsMade: 0,
      createdAt: expect.any(Number),
      runAt: body.createdAt,
      startedAt: null,
      finishedAt: null,
      lastError: null,
    });
  });

  test('every option is used', async () => {
    const { delayMs, ...options } = {
      type: 'resize', payload: { userId: 42 }, priority: 2, delayMs: 60000, maxAttempts: 5,
      backoffMs: 2000, jitter: true, timeoutMs: 15000, idempotencyKey: 'k',
    };
    const { status, body } = await add({ ...options, delayMs });

    expect(status).toBe(201);
    expect(body).toMatchObject({ ...options, state: 'delayed', runAt: body.createdAt + delayMs });
  });

  test.each([[null], [0], ['text'], [[1, 2]], [{ a: { b: null } }]])('keeps the payload %j', async (payload) => {
    expect((await add({ type: 't', payload })).body.payload).toEqual(payload);
  });

  test('a repeated idempotency key returns 200 and the same job', async () => {
    const first = await add({ type: 't', idempotencyKey: 'k' });
    const second = await add({ type: 'other', idempotencyKey: 'k' });

    expect([first.status, second.status]).toEqual([201, 200]);
    expect(second.body).toEqual(first.body);
  });

  test.each([
    ['type', ['a', 'a'.repeat(64)], ['', 'a'.repeat(65), 5, null]],
    ['priority', [0, 9], [-1, 10, 2.5, 'high', '5', null]],
    ['delayMs', [0, 31_536_000_000], [-1, 31_536_000_001, 1.5, '0']],
    ['maxAttempts', [1, 100], [0, 101, 1.5]],
    ['backoffMs', [1, 3_600_000], [0, 3_600_001, 1.5]],
    ['jitter', [true, false], ['true', 1, null]],
    ['timeoutMs', [100, 86_400_000], [99, 86_400_001, 100.5]],
    ['idempotencyKey', ['k', 'k'.repeat(200)], ['', 'k'.repeat(201), 5, null]],
  ])('%s is checked', async (name, good, bad) => {
    for (const value of bad) {
      const response = await add({ type: 't', [name]: value });
      expect([value, response]).toEqual([value, error(400, 'INVALID_REQUEST')]);
      expect(response.body.error.message).toContain(name);
    }
    expect(await jobCount()).toBe(0);

    for (const value of good) {
      expect([value, (await add({ type: 't', [name]: value })).status]).toEqual([value, 201]);
    }
  });

  test.each([
    ['no body', undefined],
    ['an array', []],
    ['broken JSON', '{"type":'],
    ['no type', {}],
    ['an unknown field', { type: 't', prioritty: 1 }],
    ['the name of a built-in property', { type: 't', constructor: 1 }],
  ])('rejects %s', async (_, body) => {
    expect(await add(body)).toEqual(error(400, 'INVALID_REQUEST'));
    expect(await jobCount()).toBe(0);
  });

  test('rejects a body over 100 KB', async () => {
    expect(await add({ type: 't', payload: 'x'.repeat(110_000) })).toEqual(error(413, 'BODY_TOO_LARGE'));
  });

  test.each(['a%3Ab', 'a%7Db', 'a'.repeat(65)])('rejects the queue name %s', async (name) => {
    expect(await add({ type: 't' }, name)).toEqual(error(400, 'INVALID_REQUEST'));
  });
});

describe('getting a job', () => {
  test('returns the job, without its lease token', async () => {
    await enqueue();
    const { leaseToken, ...job } = await claim();

    expect(leaseToken).toEqual(expect.any(String));
    expect(await get(`/jobs/${job.id}`)).toEqual({ status: 200, body: job });
  });

  test('an unknown ID, or one from another queue, returns 404', async () => {
    const { job } = await enqueue({ queue: newQueue() });

    expect(await get('/jobs/missing')).toEqual(error(404, 'JOB_NOT_FOUND'));
    expect(await get(`/jobs/${job.id}`)).toEqual(error(404, 'JOB_NOT_FOUND'));
  });
});

describe('listing jobs', () => {
  const ids = ({ body }) => body.jobs.map((job) => job.id);

  test('waiting jobs come in the order they will be claimed, in pages', async () => {
    const added = {};
    for (const priority of [5, 0, 9]) added[priority] = (await enqueue({ priority })).job.id;

    expect(ids(await get('/jobs?state=waiting'))).toEqual([added[0], added[5], added[9]]);
    expect(ids(await get('/jobs?state=waiting&limit=1&offset=1'))).toEqual([added[5]]);
    expect(ids(await get('/jobs?state=waiting&offset=3'))).toEqual([]);
  });

  test('dead jobs come newest first', async () => {
    const first = await deadJob();
    await sleep(5);
    const second = await deadJob();

    expect(ids(await get('/jobs?state=dead'))).toEqual([second.id, first.id]);
  });

  test('active jobs do not show their lease token', async () => {
    await enqueue();
    await claim();
    const { body } = await get('/jobs?state=active');

    expect(body.jobs).toHaveLength(1);
    expect(body.jobs[0]).not.toHaveProperty('leaseToken');
  });

  test('the default limit is 20', async () => {
    await Promise.all(Array.from({ length: 25 }, () => enqueue()));

    expect((await get('/jobs?state=waiting')).body.jobs).toHaveLength(20);
    expect((await get('/jobs?state=waiting&limit=100')).body.jobs).toHaveLength(25);
  });

  test.each([
    '', '?state=unknown', '?state=dead&limit=0', '?state=dead&limit=101', '?state=dead&limit=abc',
    '?state=dead&limit=', '?state=dead&limit=1&limit=2', '?state=dead&offset=-1', '?state=dead&offset=1.5',
  ])('rejects the query "%s"', async (query) => {
    expect(await get(`/jobs${query}`)).toEqual(error(400, 'INVALID_REQUEST'));
  });
});

describe('stats', () => {
  test('counts the jobs in each state', async () => {
    await deadJob();
    await enqueue();
    await claim();
    await enqueue({ delayMs: 60000 });
    await enqueue();
    await enqueue();

    expect(await get('/stats')).toEqual({
      status: 200,
      body: { waiting: 2, delayed: 1, active: 1, failed: 0, completed: 0, dead: 1 },
    });
  });

  test('completed jobs are counted and listed until their record expires', async () => {
    await enqueue();
    const job = await claim();
    await completeJob(redis, 'default', job, 1);
    expect((await get('/stats')).body.completed).toBe(1);
    expect((await get('/jobs?state=completed')).body.jobs).toHaveLength(1);

    await sleep(1100);
    expect(await redis.zcard(keys.completed)).toBe(1); // The ID is still there.
    expect((await get('/stats')).body.completed).toBe(0);
    expect((await get('/jobs?state=completed')).body.jobs).toEqual([]);
  });
});

describe('retrying a job', () => {
  test('a dead job goes back to waiting', async () => {
    const { id } = await deadJob();
    const { status, body } = await request('POST', `/queues/${queue}/jobs/${id}/retry`);

    expect(status).toBe(200);
    expect(body).toMatchObject({ id, state: 'waiting', attemptsMade: 0, lastError: 'boom' });
    expect(body).not.toHaveProperty('leaseToken');
  });

  test('a job that is not dead returns 409', async () => {
    const { job } = await enqueue();
    expect(await request('POST', `/queues/${queue}/jobs/${job.id}/retry`)).toEqual(error(409, 'JOB_NOT_DEAD'));
  });

  test('an unknown job returns 404', async () => {
    expect(await request('POST', `/queues/${queue}/jobs/missing/retry`)).toEqual(error(404, 'JOB_NOT_FOUND'));
  });
});

describe('other errors', () => {
  test('an unknown path returns 404', async () => {
    expect(await request('GET', '/nothing')).toEqual(error(404, 'NOT_FOUND'));
  });

  test('every endpoint returns 503, quickly, when Redis is down', async () => {
    jest.spyOn(console, 'error').mockImplementation(() => {}); // Connection errors.
    const down = createRedisClient('redis://127.0.0.1:1', FAIL_FAST); // Nothing listens there.
    loadScripts(down);
    try {
      const base = await serve(down);
      const start = Date.now();
      for (const [method, path, body] of [
        ['POST', '/queues/q/jobs', { type: 't' }],
        ['GET', '/queues/q/jobs/1'],
        ['GET', '/queues/q/jobs?state=dead'],
        ['GET', '/queues/q/stats'],
        ['POST', '/queues/q/jobs/1/retry'],
      ]) {
        expect([path, await request(method, path, body, base)]).toEqual([path, error(503, 'REDIS_UNAVAILABLE')]);
      }
      expect(Date.now() - start).toBeLessThan(1000);
    } finally {
      down.disconnect();
    }
  });

  test('an unexpected error returns 500 without details', async () => {
    const log = jest.spyOn(console, 'error').mockImplementation(() => {});
    await redis.set(keys.waiting, 'not a sorted set');
    const response = await get('/stats');

    expect(response).toEqual(error(500, 'INTERNAL_ERROR'));
    expect(response.body.error.message).toBe('Something went wrong');
    expect(log).toHaveBeenCalledTimes(1);
  });
});
