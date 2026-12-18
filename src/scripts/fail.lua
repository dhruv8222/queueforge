-- KEYS: 4
-- Records a lost attempt (the handler threw or timed out), if the caller still
-- holds the lease. The job goes to failed, or to dead if no attempts remain.
--
-- KEYS[1] job hash   KEYS[2] active   KEYS[3] failed   KEYS[4] dead
-- ARGV[1] job ID
-- ARGV[2] lease token
-- ARGV[3] error message
-- ARGV[4] random number from 0 up to 1, for jitter
--
-- Returns the new state, or nil if the caller no longer holds the job.

local MAX_BACKOFF_MS = 3600000 -- 1 hour

local id = ARGV[1]
local job = redis.call('HMGET', KEYS[1],
  'state', 'leaseToken', 'attemptsMade', 'maxAttempts', 'backoffMs', 'jitter')
if job[1] ~= 'active' or job[2] ~= ARGV[2] then
  return nil
end
local attemptsMade = tonumber(job[3])
local maxAttempts = tonumber(job[4])
local backoffMs = tonumber(job[5])
local jitter = job[6] == 'true'

-- TIME returns seconds, and microseconds within that second.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

redis.call('ZREM', KEYS[2], id)
redis.call('HDEL', KEYS[1], 'leaseToken')
redis.call('HSET', KEYS[1], 'lastError', ARGV[3])

-- Keep the rest of this file in step with reap.lua, which has the same rule.
if attemptsMade >= maxAttempts then
  local finishedAt = string.format('%.0f', now)
  redis.call('HSET', KEYS[1], 'state', 'dead', 'finishedAt', finishedAt)
  redis.call('ZADD', KEYS[4], finishedAt, id)
  return 'dead'
end

local pause = math.min(backoffMs * 2 ^ (attemptsMade - 1), MAX_BACKOFF_MS)
if jitter then
  pause = pause * (0.5 + 0.5 * tonumber(ARGV[4]))
end
local runAt = string.format('%.0f', now + math.floor(pause))
redis.call('HSET', KEYS[1], 'state', 'failed', 'runAt', runAt)
redis.call('ZADD', KEYS[3], runAt, id)
return 'failed'
