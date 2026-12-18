import { setTimeout as sleep } from 'node:timers/promises';
import { claimJob, promoteJobs, reapJobs } from '../lib/jobs.js';
import { runJob } from './run-job.js';

// Starts a worker that runs one job at a time from one queue.
// Returns a stop() function, which waits for the current job to finish.
export function startWorker(options) {
  const settings = {
    random: Math.random,
    leaseMs: 30_000,
    heartbeatMs: 10_000,
    idleMs: 500, // Pause after finding the queue empty.
    maintenanceMs: 1000, // Pause between promote and reap runs.
    ...options,
  };
  const stopping = new AbortController();

  const loops = Promise.all([
    processJobs(settings, stopping.signal),
    maintainQueue(settings, stopping.signal),
  ]);

  return async function stop() {
    stopping.abort();
    await loops;
  };
}

async function processJobs(settings, signal) {
  const { redis, project, queue, leaseMs, idleMs } = settings;

  while (!signal.aborted) {
    const job = await orNull('claim', () => claimJob(redis, project, queue, leaseMs));
    if (job) {
      await runJob(redis, project, job, settings);
    } else {
      await pause(idleMs, signal);
    }
  }
}

// Runs beside processJobs, so it continues while a handler is waiting.
// It is a loop, not setInterval, so a slow run cannot overlap the next one.
async function maintainQueue(settings, signal) {
  const { redis, project, queue, random, maintenanceMs } = settings;

  while (!signal.aborted) {
    await orNull('promote', () => promoteJobs(redis, project, queue));
    await orNull('reap', () => reapJobs(redis, project, queue, random));
    await pause(maintenanceMs, signal);
  }
}

// A Redis problem should not end the worker: log it, and the loop tries again.
async function orNull(name, action) {
  try {
    return await action();
  } catch (err) {
    console.error(`${name} did not reach Redis: ${err.message}`);
    return null;
  }
}

// Sleeps, but returns early when the worker is told to stop.
async function pause(ms, signal) {
  try {
    await sleep(ms, undefined, { signal });
  } catch {
    // Stopped early. The loop checks signal.aborted next.
  }
}
