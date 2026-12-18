import { STATES } from '../lib/keys.js';
import { invalidRequest } from './errors.js';

const ONE_HOUR_MS = 3_600_000;
const ONE_DAY_MS = 86_400_000;
const ONE_YEAR_MS = 365 * ONE_DAY_MS;

// Each rule has a check, and words that complete the sentence "<name> must be ...".
const wholeNumber = (min, max) => ({
  check: (value) => Number.isInteger(value) && value >= min && value <= max,
  words: `a whole number from ${min} to ${max}`,
});
const text = (maxLength) => ({
  check: (value) => typeof value === 'string' && value.length >= 1 && value.length <= maxLength,
  words: `a string of 1 to ${maxLength} characters`,
});

// The body of POST /queues/:queue/jobs, from section 3 of docs/DESIGN.md.
const JOB_FIELDS = {
  type: { ...text(64), required: true },
  payload: { check: () => true, default: {} }, // Any JSON is allowed.
  priority: { ...wholeNumber(0, 9), default: 5 },
  delayMs: { ...wholeNumber(0, ONE_YEAR_MS), default: 0 },
  maxAttempts: { ...wholeNumber(1, 100), default: 3 },
  backoffMs: { ...wholeNumber(1, ONE_HOUR_MS), default: 1000 },
  jitter: { check: (value) => typeof value === 'boolean', words: 'true or false', default: false },
  timeoutMs: { ...wholeNumber(100, ONE_DAY_MS), default: 60_000 },
  idempotencyKey: { ...text(200), default: null },
};

// Returns a complete job, with defaults filled in, or throws a 400 error.
export function validateJob(body) {
  if (typeof body !== 'object' || body === null || Array.isArray(body)) {
    throw invalidRequest('Send a JSON object, with the header Content-Type: application/json');
  }
  // Catches typos, which would otherwise be ignored without a word.
  const unknown = Object.keys(body).find((name) => !Object.hasOwn(JOB_FIELDS, name));
  if (unknown !== undefined) {
    throw invalidRequest(`Unknown field "${unknown}"`);
  }

  const job = {};
  for (const [name, field] of Object.entries(JOB_FIELDS)) {
    if (Object.hasOwn(body, name)) {
      if (!field.check(body[name])) throw invalidRequest(`${name} must be ${field.words}`);
      job[name] = body[name];
    } else {
      if (field.required) throw invalidRequest(`${name} is required`);
      job[name] = field.default;
    }
  }
  return job;
}

// Checks ?state=...&limit=...&offset=...
export function validateListQuery(query) {
  if (!STATES.includes(query.state)) {
    throw invalidRequest(`state must be one of: ${STATES.join(', ')}`);
  }
  return {
    state: query.state,
    limit: parseQueryNumber('limit', query.limit ?? '20', wholeNumber(1, 100)),
    offset: parseQueryNumber('offset', query.offset ?? '0', wholeNumber(0, 1_000_000_000)),
  };
}

// Query values are strings, or arrays if a name is repeated.
function parseQueryNumber(name, value, rule) {
  const number = typeof value === 'string' && /^\d+$/.test(value) ? Number(value) : NaN;
  if (!rule.check(number)) throw invalidRequest(`${name} must be ${rule.words}`);
  return number;
}
