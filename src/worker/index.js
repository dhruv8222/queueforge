import 'dotenv/config'; // Loads .env into process.env.
import { loadConfigOrExit } from '../lib/config.js';
import { createRedisClient } from '../lib/redis.js';
import { loadScripts } from '../lib/scripts.js';
import { handlers } from './handlers.js';
import { startWorker } from './worker.js';

const config = loadConfigOrExit();
const redis = createRedisClient(config.redisUrl);
loadScripts(redis);

const stop = startWorker({
  redis,
  project: 'default', // The only project in v1.
  queue: config.workerQueue,
  handlers,
  retentionSeconds: config.completedRetentionSeconds,
});
console.log(`Worker started on queue "${config.workerQueue}"`);

async function shutDown() {
  console.log('Stopping after the current job. Press Ctrl+C again to stop now.');
  await stop();
  redis.disconnect();
  // Needed because a handler that ignored its timeout may still be running.
  process.exit(0);
}

// once, so that a second signal has its normal effect: stop immediately.
process.once('SIGINT', shutDown); // Ctrl+C
process.once('SIGTERM', shutDown); // kill, Docker, nodemon
