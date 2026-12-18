-- KEYS: 3
-- Finds active jobs whose lease has expired, usually because their worker
-- crashed. Each goes to failed, or to dead if no attempts remain.
--
-- KEYS[1] active   KEYS[2] failed   KEYS[3] dead
-- ARGV[1] start of every job key in this queue, "qf:{project:queue}:job:"
-- ARGV[2] error message
-- ARGV[3...] random numbers from 0 up to 1, for jitter. One per job, so their
--            count is also the most jobs this call will handle.
--
-- Returns how many jobs were moved.

local MAX_BACKOFF_MS = 3600000 -- 1 hour

-- TIME returns seconds, and microseconds within that second.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

-- The score in active is when the lease expires.
local limit = #ARGV - 2
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', string.format('%.0f', now), 'LIMIT', 0, limit)

local moved = 0
for i, id in ipairs(ids) do
  local jobKey = ARGV[1] .. id -- Not in KEYS: we only learn the ID here.
  local job = redis.call('HMGET', jobKey,
    'state', 'attemptsMade', 'maxAttempts', 'backoffMs', 'jitter')

  redis.call('ZREM', KEYS[1], id)

  -- This should always be true. If not, the ID was a leftover, now removed.
  if job[1] == 'active' then
    local attemptsMade = tonumber(job[2])
    local maxAttempts = tonumber(job[3])
    local backoffMs = tonumber(job[4])
    local jitter = job[5] == 'true'

    -- Without the token, the old worker can no longer change this job.
    redis.call('HDEL', jobKey, 'leaseToken')
    redis.call('HSET', jobKey, 'lastError', ARGV[2])

    -- Keep this in step with fail.lua, which has the same rule.
    if attemptsMade >= maxAttempts then
      local finishedAt = string.format('%.0f', now)
      redis.call('HSET', jobKey, 'state', 'dead', 'finishedAt', finishedAt)
      redis.call('ZADD', KEYS[3], finishedAt, id)
    else
      local pause = math.min(backoffMs * 2 ^ (attemptsMade - 1), MAX_BACKOFF_MS)
      if jitter then
        pause = pause * (0.5 + 0.5 * tonumber(ARGV[2 + i]))
      end
      local runAt = string.format('%.0f', now + math.floor(pause))
      redis.call('HSET', jobKey, 'state', 'failed', 'runAt', runAt)
      redis.call('ZADD', KEYS[2], runAt, id)
    end
    moved = moved + 1
  end
end
return moved
