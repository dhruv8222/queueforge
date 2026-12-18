import 'dotenv/config'; // Loads .env into process.env.
import { loadConfigOrExit } from '../lib/config.js';

const config = loadConfigOrExit();
console.log(`API config OK (port ${config.port}). No server yet.`);
