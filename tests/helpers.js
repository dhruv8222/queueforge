// Shared setup for tests that use the Docker Redis: docker compose up -d
// Importing this file also registers the hooks below.
import 'dotenv/config';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { loadConfig } from '../src/lib/config.js';
import { claimJob, enqueueJob, promoteJobs, reapJobs } from '../src/lib/jobs.js';
import { queueKeys } from '../src/lib/keys.js';
import { createRedisClient } from '../src/lib/redis.js';
import { loadScripts } from '../src/lib/scripts.js';

const STATES = ['waiting', 'delayed', 'active', 'failed', 'completed', 'dead'];

const clients = [];
const usedQueues = [];

// beforeEach gives these new values, and importing files see the change.
export let redis;
export let queue;
export let keys;

export function connect() {
  const client = createRedisClient(loadConfig().redisUrl);
  loadScripts(client);
  clients.push(client);
  return client;
}

// A random name per test, so tests cannot affect each other or real queues.
export function newQueue() {
  const name = `test-${randomUUID()}`;
  usedQueues.push(name);
  return name;
}

beforeAll(async () => {
  redis = connect();
  await redis.ping();
});

beforeEach(() => {
  queue = newQueue();
  keys = queueKeys('default', queue);
});

afterEach(async () => {
  for (const name of usedQueues.splice(0)) {
    const found = await allKeys(name);
    if (found.length > 0) await redis.del(found);
  }
});

afterAll(() => Promise.all(clients.map((client) => client.quit())));

async function allKeys(name) {
  const found = [];
  for await (const batch of redis.scanStream({ match: `qf:{default:${name}}:*`, count: 1000 })) {
    found.push(...batch);
  }
  return found;
}

function makeJob(overrides = {}) {
  return {
    queue,
    type: 'send-email',
    payload: { userId: 42 },
    priority: 5,
    delayMs: 0,
    maxAttempts: 3,
    backoffMs: 1000,
    jitter: false,
    timeoutMs: 60000,
    ...overrides,
  };
}

export const enqueue = (overrides, client = redis) => enqueueJob(client, 'default', makeJob(overrides));

// Which state collections hold this ID? The design says exactly one should.
export async function collectionsHolding(id) {
  const scores = await Promise.all(STATES.map((state) => redis.zscore(keys[state], id)));
  return STATES.filter((_, i) => scores[i] !== null);
}

export async function jobCount() {
  return (await allKeys(queue)).filter((key) => key.startsWith(keys.job(''))).length;
}

export const claim = (leaseMs) => claimJob(redis, 'default', queue, leaseMs);
export const record = (job) => redis.hgetall(keys.job(job.id));

// Worker A claims a job and "crashes", then worker B claims the same job.
export async function loseLease() {
  await enqueue({ backoffMs: 1 });
  const a = await claim(1);
  await sleep(20); // A's lease expires.
  await reapJobs(redis, 'default', queue);
  await sleep(20); // The backoff passes.
  await promoteJobs(redis, 'default', queue);
  return { a, b: await claim() };
}
