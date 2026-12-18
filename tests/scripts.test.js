import { jest } from '@jest/globals'; // Not a global in ES modules.
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { loadScripts } from '../src/lib/scripts.js';

let dir;
let redis;

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'queueforge-'));
  redis = { get() {}, defineCommand: jest.fn() };
});
afterEach(() => rmSync(dir, { recursive: true }));

const addFile = (name, text) => writeFileSync(join(dir, name), text);

test('registers each .lua file and ignores other files', () => {
  const one = '-- KEYS: 2\nreturn 1';
  const two = '-- KEYS: 0\r\nreturn 2';
  addFile('one.lua', one);
  addFile('two.lua', two);
  addFile('notes.txt', 'not a script');

  loadScripts(redis, dir);

  expect(redis.defineCommand.mock.calls).toEqual([
    ['one', { numberOfKeys: 2, lua: one }],
    ['two', { numberOfKeys: 0, lua: two }],
  ]);
});

test.each(['return 1', '-- KEYS: two\nreturn 1', '\n-- KEYS: 1\nreturn 1'])('rejects a bad first line: %j', (lua) => {
  addFile('bad.lua', lua);
  expect(() => loadScripts(redis, dir)).toThrow('bad.lua: the first line must be');
});

test('refuses to replace an existing client method', () => {
  addFile('get.lua', '-- KEYS: 1\nreturn 1');
  expect(() => loadScripts(redis, dir)).toThrow('already has "get"');
});

test('fails if the folder does not exist', () => {
  expect(() => loadScripts(redis, join(dir, 'missing'))).toThrow('ENOENT');
});
