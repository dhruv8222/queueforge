import { readdirSync, readFileSync } from 'node:fs';
import { basename, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const SCRIPTS_DIR = fileURLToPath(new URL('../scripts/', import.meta.url));

// Registers every .lua file as a method on the client: claim.lua becomes
// redis.claim(...). Synchronous file reads are fine: this runs once, at startup.
export function loadScripts(redis, dir = SCRIPTS_DIR) {
  const files = readdirSync(dir).filter((file) => file.endsWith('.lua'));

  for (const file of files) {
    const name = basename(file, '.lua');
    // Without this check, a file called get.lua would replace redis.get.
    if (name in redis) {
      throw new Error(`${file}: the Redis client already has "${name}"`);
    }

    const lua = readFileSync(join(dir, file), 'utf8');
    redis.defineCommand(name, { numberOfKeys: readKeyCount(file, lua), lua });
  }
}

// The first line must be like "-- KEYS: 2". ioredis uses the number to split
// the arguments of a call into KEYS (the first 2) and ARGV (the rest).
function readKeyCount(file, lua) {
  const match = lua.match(/^-- KEYS: (\d+)[ \t]*\r?(?:\n|$)/);
  if (!match) {
    throw new Error(`${file}: the first line must be like "-- KEYS: 2"`);
  }
  return Number(match[1]);
}
