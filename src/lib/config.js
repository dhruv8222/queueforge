// Reads settings from environment variables and rejects invalid ones.

import { assertValidName } from './keys.js';

const DEFAULTS = {
  REDIS_URL: 'redis://localhost:6379',
  PORT: '3000',
  COMPLETED_RETENTION_SECONDS: '86400', // 24 hours
  WORKER_QUEUE: 'email',
};

// 100 years. Far larger values would give Redis an expiry time it rejects.
const MAX_RETENTION_SECONDS = 3_153_600_000;

// `env` is a parameter so tests can pass a plain object.
export function loadConfig(env = process.env) {
  // Only a missing variable gets its default. An empty one ("PORT=") stays
  // empty and fails validation, because it is probably a mistake.
  const read = (name) => env[name] ?? DEFAULTS[name];

  return {
    redisUrl: parseRedisUrl(read('REDIS_URL')),
    port: parseWholeNumber('PORT', read('PORT'), 65535),
    completedRetentionSeconds: parseWholeNumber(
      'COMPLETED_RETENTION_SECONDS',
      read('COMPLETED_RETENTION_SECONDS'),
      MAX_RETENTION_SECONDS,
    ),
    workerQueue: parseQueueName(read('WORKER_QUEUE')),
  };
}

// For entry points: print a clear message and stop, instead of a stack trace.
export function loadConfigOrExit() {
  try {
    return loadConfig();
  } catch (err) {
    console.error(`Refusing to start: ${err.message}`);
    process.exit(1);
  }
}

function parseWholeNumber(name, text, max) {
  // The regex comes first because Number() is too forgiving:
  // Number('') is 0 and Number('1e3') is 1000.
  const value = /^\d+$/.test(text) ? Number(text) : NaN;
  if (!(value >= 1 && value <= max)) {
    throw new Error(`${name} must be a whole number from 1 to ${max}, got "${text}"`);
  }
  return value;
}

function parseQueueName(text) {
  assertValidName('WORKER_QUEUE', text);
  return text;
}

function parseRedisUrl(text) {
  const url = URL.canParse(text) ? new URL(text) : null;
  const isRedis = url?.protocol === 'redis:' || url?.protocol === 'rediss:';
  if (!isRedis || !url.hostname) {
    // Do not include the value: it may contain a password.
    throw new Error('REDIS_URL must look like redis://host:port or rediss://host:port');
  }
  return text;
}
