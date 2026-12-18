import express from 'express';
import { authenticate } from './authenticate.js';
import { ApiError } from './errors.js';
import { createRoutes } from './routes.js';

// Builds the app without starting it, so tests can choose the port and client.
export function createApp(redis) {
  const app = express();
  app.use(authenticate);
  app.use(express.json()); // Rejects bodies over 100 KB.
  app.use(createRoutes(redis));
  app.use(() => {
    throw new ApiError(404, 'NOT_FOUND', 'No such endpoint');
  });

  // Express knows this is the error handler because it has four parameters.
  app.use((err, req, res, next) => {
    const { status, code, message } = toApiError(err, redis);
    res.status(status).json({ error: { code, message } });
  });
  return app;
}

function toApiError(err, redis) {
  if (err instanceof ApiError) return err;

  // Express itself rejected the request, for example because of broken JSON.
  if (err.status === 413) return new ApiError(413, 'BODY_TOO_LARGE', 'The body must be at most 100 KB');
  if (err.status >= 400 && err.status < 500) {
    return new ApiError(err.status, 'INVALID_REQUEST', 'The request could not be read. Is the body valid JSON?');
  }

  if (isRedisUnavailable(err, redis)) {
    return new ApiError(503, 'REDIS_UNAVAILABLE', 'The job store is unavailable. Try again soon');
  }

  // Probably a bug. Log where it happened, but do not show the client.
  console.error(err.stack);
  return new ApiError(500, 'INTERNAL_ERROR', 'Something went wrong');
}

function isRedisUnavailable(err, redis) {
  return (
    redis.status !== 'ready' || // Not connected.
    err.name === 'MaxRetriesPerRequestError' || // Disconnected during the command.
    err.message === 'Command timed out' // Connected, but not answering.
  );
}
