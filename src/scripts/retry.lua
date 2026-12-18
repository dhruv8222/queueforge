-- KEYS: 3
-- Moves a dead job back to waiting, with a full set of attempts.
--
-- KEYS[1] job hash   KEYS[2] dead   KEYS[3] waiting
-- ARGV[1] job ID
--
-- Returns { "retried", the job hash as a flat list }, { "not_found" } or
-- { "not_dead" }.

local PRIORITY_STEP = 1e13 -- must match enqueue.lua

local id = ARGV[1]
local job = redis.call('HMGET', KEYS[1], 'state', 'priority')
if not job[1] then
  return { 'not_found' }
end
if job[1] ~= 'dead' then
  return { 'not_dead' }
end

-- TIME returns seconds, and microseconds within that second.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

-- lastError stays, so the reason it died is visible until it fails again.
redis.call('HSET', KEYS[1],
  'state', 'waiting',
  'attemptsMade', 0,
  'runAt', string.format('%.0f', now))
redis.call('HDEL', KEYS[1], 'finishedAt')

redis.call('ZREM', KEYS[2], id)
redis.call('ZADD', KEYS[3], string.format('%.0f', tonumber(job[2]) * PRIORITY_STEP + now), id)
return { 'retried', redis.call('HGETALL', KEYS[1]) }
