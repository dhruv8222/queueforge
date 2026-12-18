import 'dotenv/config'; // Loads .env into process.env.
import { loadConfigOrExit } from '../lib/config.js';
import { createRedisClient, FAIL_FAST } from '../lib/redis.js';
import { loadScripts } from '../lib/scripts.js';
import { createApp } from './app.js';

const config = loadConfigOrExit();
const redis = createRedisClient(config.redisUrl, FAIL_FAST);
loadScripts(redis);

// v1 has no authentication, so accept connections from this machine only.
const server = createApp(redis).listen(config.port, '127.0.0.1', (err) => {
  if (err) {
    console.error(`Could not start the API: ${err.message}`);
    process.exit(1);
  }
  console.log(`API listening on http://127.0.0.1:${config.port}`);
});

function shutDown() {
  // Stops new connections, and waits for requests that are in progress.
  server.close(() => redis.disconnect());
}
process.once('SIGINT', shutDown); // Ctrl+C
process.once('SIGTERM', shutDown); // kill, Docker
