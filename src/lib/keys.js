// Builds Redis key names, as listed in section 2 of docs/DESIGN.md.

export const STATES = ['waiting', 'delayed', 'active', 'failed', 'completed', 'dead'];

// Excluding ":" and braces means a name cannot break the key format.
const VALID_NAME = /^[A-Za-z0-9_-]{1,64}$/;

export function queueKeys(project, queue) {
  assertValidName('project', project);
  assertValidName('queue', queue);

  // Redis Cluster uses only the part in braces to place a key,
  // so all of one queue's keys stay together.
  const prefix = `qf:{${project}:${queue}}:`;

  return {
    waiting: `${prefix}waiting`,
    delayed: `${prefix}delayed`,
    active: `${prefix}active`,
    failed: `${prefix}failed`,
    completed: `${prefix}completed`,
    dead: `${prefix}dead`,
    job: (id) => `${prefix}job:${id}`,
    idem: (idempotencyKey) => `${prefix}idem:${idempotencyKey}`,
  };
}

export function isValidName(name) {
  // The type check matters: test() would turn undefined into "undefined".
  return typeof name === 'string' && VALID_NAME.test(name);
}

export function assertValidName(label, name) {
  if (!isValidName(name)) {
    throw new Error(`Invalid ${label} name: use 1-64 letters, digits, "-" or "_"`);
  }
}
