import { Redis } from 'ioredis';

// A function, not a shared client, so importing this file opens no connection.
// The caller must close the client, with quit() or disconnect().
export function createRedisClient(url) {
  const redis = new Redis(url);

  // ioredis reconnects by itself; this only reports the problem.
  // Log just the message: the full error or URL could reveal a password.
  redis.on('error', (err) => {
    console.error(`Redis error: ${err.message || err.code}`);
  });

  return redis;
}
