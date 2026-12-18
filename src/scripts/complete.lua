-- KEYS: 3
-- Moves an active job to completed, if the caller still holds its lease.
--
-- KEYS[1] job hash   KEYS[2] active   KEYS[3] completed
-- ARGV[1] job ID
-- ARGV[2] lease token
-- ARGV[3] how long to keep the record, in seconds
--
-- Returns 1 if completed, or 0 if the caller no longer holds the job.

local id = ARGV[1]

local job = redis.call('HMGET', KEYS[1], 'state', 'leaseToken')
if job[1] ~= 'active' or job[2] ~= ARGV[2] then
  return 0
end

-- TIME returns seconds, and microseconds within that second.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local deleteAt = string.format('%.0f', now + tonumber(ARGV[3]) * 1000)

redis.call('HSET', KEYS[1], 'state', 'completed', 'finishedAt', string.format('%.0f', now))
redis.call('HDEL', KEYS[1], 'leaseToken')
redis.call('PEXPIREAT', KEYS[1], deleteAt) -- Redis deletes the record by itself.

redis.call('ZREM', KEYS[2], id)
redis.call('ZADD', KEYS[3], deleteAt, id)

-- Redis cannot expire single members of a sorted set, so remove the IDs of
-- already deleted records here.
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', string.format('%.0f', now))
return 1
