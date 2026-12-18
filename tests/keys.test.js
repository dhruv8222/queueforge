import { queueKeys } from '../src/lib/keys.js';

test('builds the exact key names from the design', () => {
  const { job, idem, ...stateKeys } = queueKeys('default', 'email');

  expect(stateKeys).toEqual({
    waiting: 'qf:{default:email}:waiting',
    delayed: 'qf:{default:email}:delayed',
    active: 'qf:{default:email}:active',
    failed: 'qf:{default:email}:failed',
    completed: 'qf:{default:email}:completed',
    dead: 'qf:{default:email}:dead',
  });
  expect(job('123')).toBe('qf:{default:email}:job:123');
  expect(idem('welcome-42')).toBe('qf:{default:email}:idem:welcome-42');
});

test('accepts a 64-character name', () => {
  expect(() => queueKeys('default', 'a'.repeat(64))).not.toThrow();
});

test.each(['', 'a:b', 'a{b', 'a}b', 'a b', 'email\n', 'a'.repeat(65), undefined])('rejects the name %j', (name) => {
  expect(() => queueKeys('default', name)).toThrow('Invalid queue name');
  expect(() => queueKeys(name, 'email')).toThrow('Invalid project name');
});
