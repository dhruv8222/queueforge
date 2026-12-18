import 'dotenv/config'; // Loads .env into process.env.
import { loadConfigOrExit } from '../lib/config.js';

const config = loadConfigOrExit();
console.log(`Worker config OK (completed jobs kept ${config.completedRetentionSeconds}s). No job loop yet.`);
