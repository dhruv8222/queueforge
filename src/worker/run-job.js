import { completeJob, failJob, heartbeatJob } from '../lib/jobs.js';

// Runs the handler for one claimed job and reports the result to Redis.
// A handler is called as handler(job, { signal }). Finishing means success,
// and throwing means the attempt failed.
export async function runJob(redis, project, job, options) {
  const { handlers, retentionSeconds, random, leaseMs, heartbeatMs } = options;

  const heartbeat = setInterval(() => {
    // A missed heartbeat is not fatal: the next one may work, and if none do,
    // the lease expires and another worker recovers the job.
    heartbeatJob(redis, project, job, leaseMs).catch((err) => logRedisProblem('heartbeat', job, err));
  }, heartbeatMs);

  let failure = null;
  try {
    await runHandler(handlers, job, () => clearInterval(heartbeat));
  } catch (err) {
    failure = { message: err?.message ?? String(err) }; // Code can throw anything, even null.
  } finally {
    clearInterval(heartbeat);
  }

  // This is outside the try above on purpose. If complete cannot reach Redis,
  // the handler still succeeded, so it must not be reported as a failure.
  try {
    const result = failure
      ? await failJob(redis, project, job, failure.message, random)
      : await completeJob(redis, project, job, retentionSeconds);
    logResult(job, failure, result);
  } catch (err) {
    logRedisProblem('report', job, err); // The lease will expire, then reap recovers the job.
  }
}

// Settles when the handler finishes or timeoutMs passes, whichever is first.
async function runHandler(handlers, job, stopHeartbeat) {
  // hasOwn, because handlers['constructor'] exists on every object.
  if (!Object.hasOwn(handlers, job.type)) {
    throw new Error('No handler for this job type');
  }

  const controller = new AbortController();
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => {
      // Stop the heartbeat first, so that the lease expires even if the
      // failure cannot be reported.
      stopHeartbeat();
      reject(new Error(`Timed out after ${job.timeoutMs} ms`));
      controller.abort();
    }, job.timeoutMs);
  });

  // The async wrapper turns an immediate throw into a rejected promise.
  const handler = (async () => handlers[job.type](job, { signal: controller.signal }))();

  try {
    // race also ignores whatever the slower one does later.
    await Promise.race([handler, timeout]);
  } finally {
    clearTimeout(timer);
  }
}

// Payloads and error messages may contain secrets, so neither is logged.
function logResult(job, failure, result) {
  if (!result) {
    console.log(`Job ${job.id}: result ignored, the lease was lost`);
  } else {
    console.log(`Job ${job.id}: ${failure ? result : 'completed'} (attempt ${job.attemptsMade} of ${job.maxAttempts})`);
  }
}

function logRedisProblem(action, job, err) {
  console.error(`Job ${job.id}: ${action} did not reach Redis: ${err.message}`);
}
