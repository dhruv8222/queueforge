-- KEYS: 2
-- Renews the lease on an active job, if the caller still holds it.
--
-- KEYS[1] job hash   KEYS[2] active
-- ARGV[1] job ID
-- ARGV[2] lease token
-- ARGV[3] lease length in ms
--
-- Returns 1 if renewed, or 0 if the caller no longer holds the job.

local job = redis.call('HMGET', KEYS[1], 'state', 'leaseToken')
if job[1] ~= 'active' or job[2] ~= ARGV[2] then
  return 0
end

-- TIME returns seconds, and microseconds within that second.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

-- ZADD on an ID that is already there just changes its score.
redis.call('ZADD', KEYS[2], string.format('%.0f', now + tonumber(ARGV[3])), ARGV[1])
return 1
