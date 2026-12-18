import { Router } from 'express';
import { countJobs, enqueueJob, getJob, listJobs, retryJob } from '../lib/jobs.js';
import { isValidName } from '../lib/keys.js';
import { ApiError, invalidRequest } from './errors.js';
import { validateJob, validateListQuery } from './validate.js';

// Express 5 sends errors from async handlers to the error handler in app.js.
export function createRoutes(redis) {
  const router = Router();

  // Runs before any route that has :queue in its path.
  router.param('queue', (req, res, next, queue) => {
    next(isValidName(queue) ? undefined : invalidRequest('The queue name must be 1-64 letters, digits, "-" or "_"'));
  });

  router.post('/queues/:queue/jobs', async (req, res) => {
    const job = { ...validateJob(req.body), queue: req.params.queue };
    const result = await enqueueJob(redis, req.project, job);
    res.status(result.created ? 201 : 200).json(toResponse(result.job));
  });

  router.get('/queues/:queue/jobs', async (req, res) => {
    const options = validateListQuery(req.query);
    const jobs = await listJobs(redis, req.project, req.params.queue, options);
    res.json({ jobs: jobs.map(toResponse) });
  });

  router.get('/queues/:queue/jobs/:id', async (req, res) => {
    const job = await getJob(redis, req.project, req.params.queue, req.params.id);
    if (!job) throw jobNotFound();
    res.json(toResponse(job));
  });

  router.get('/queues/:queue/stats', async (req, res) => {
    res.json(await countJobs(redis, req.project, req.params.queue));
  });

  router.post('/queues/:queue/jobs/:id/retry', async (req, res) => {
    const { status, job } = await retryJob(redis, req.project, req.params.queue, req.params.id);
    if (status === 'not_found') throw jobNotFound();
    if (status === 'not_dead') throw new ApiError(409, 'JOB_NOT_DEAD', 'Only a dead job can be retried');
    res.json(toResponse(job));
  });

  return router;
}

const jobNotFound = () => new ApiError(404, 'JOB_NOT_FOUND', 'No job with that id');

// Every job leaves the API through here. Anyone holding the lease token could
// act as the worker, so it is never sent.
function toResponse({ leaseToken, ...job }) {
  return job;
}
