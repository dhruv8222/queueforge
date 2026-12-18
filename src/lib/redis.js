import { Redis } from 'ioredis';

// Options for the API. By default, ioredis holds commands while Redis is down,
// which suits a worker but would leave HTTP clients waiting.
export const FAIL_FAST = {
  enableOfflineQueue: false, // Not connected: fail now.
  maxRetriesPerRequest: 0, // Disconnected during a command: do not resend it.
  commandTimeout: 2000, // Connected but no answer: give up after 2 seconds.
};

// A function, not a shared client, so importing this file opens no connection.
// The caller must close the client, with quit() or disconnect().
export function createRedisClient(url, options = {}) {
  const redis = new Redis(url, options);

  // ioredis reconnects by itself; this only reports the problem.
  // Log just the message: the full error or URL could reveal a password.
  redis.on('error', (err) => {
    console.error(`Redis error: ${err.message || err.code}`);
  });

  return redis;
}
