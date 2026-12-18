import { loadConfig } from '../src/lib/config.js';

test('uses defaults when nothing is set', () => {
  expect(loadConfig({})).toEqual({
    redisUrl: 'redis://localhost:6379',
    port: 3000,
    completedRetentionSeconds: 86400,
    workerQueue: 'email',
  });
});

test('reads values from the environment', () => {
  const env = { REDIS_URL: 'rediss://example:6380', PORT: '8080', COMPLETED_RETENTION_SECONDS: '60', WORKER_QUEUE: 'images' };
  expect(loadConfig(env)).toEqual({
    redisUrl: 'rediss://example:6380',
    port: 8080,
    completedRetentionSeconds: 60,
    workerQueue: 'images',
  });
});

const badNumbers = ['', ' ', '0', '-1', '2.5', '1e3', '10abc', 'abc'];

test.each([...badNumbers, '65536'])('rejects PORT "%s"', (PORT) => {
  expect(() => loadConfig({ PORT })).toThrow('PORT must be');
});

test.each([...badNumbers, '3153600001'])('rejects COMPLETED_RETENTION_SECONDS "%s"', (value) => {
  expect(() => loadConfig({ COMPLETED_RETENTION_SECONDS: value })).toThrow('COMPLETED_RETENTION_SECONDS must be');
});

test.each(['', 'localhost:6379', 'http://localhost', 'redis://'])('rejects REDIS_URL "%s"', (REDIS_URL) => {
  expect(() => loadConfig({ REDIS_URL })).toThrow('REDIS_URL must look like');
});

test('does not reveal a password from a bad REDIS_URL', () => {
  expect(() => loadConfig({ REDIS_URL: 'http://:hunter2@host' })).toThrow(
    expect.objectContaining({ message: expect.not.stringContaining('hunter2') }),
  );
});

test.each(['', 'a:b'])('rejects WORKER_QUEUE "%s"', (WORKER_QUEUE) => {
  expect(() => loadConfig({ WORKER_QUEUE })).toThrow('Invalid WORKER_QUEUE name');
});
