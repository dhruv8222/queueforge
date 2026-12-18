import { setTimeout as sleep } from 'node:timers/promises';

// One function per job type. A job may run twice, so each should be idempotent.
export const handlers = {
  // An example: it only waits, and sends nothing.
  'send-email': async (job, { signal }) => {
    await sleep(1000, undefined, { signal });
  },
};
