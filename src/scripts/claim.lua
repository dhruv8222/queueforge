-- KEYS: 2
-- Moves the most urgent waiting job to active and gives the caller a lease.
--
-- KEYS[1] waiting   KEYS[2] active
-- ARGV[1] start of every job key in this queue, "qf:{project:queue}:job:"
-- ARGV[2] lease token
-- ARGV[3] lease length in ms
--
-- Returns the job hash as a flat list, or nil if nothing is waiting.

local token = ARGV[2]
local leaseMs = tonumber(ARGV[3])

-- TIME returns seconds, and microseconds within that second.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

while true do
  -- Returns { id, score }, or an empty list if nothing is waiting.
  local id = redis.call('ZPOPMIN', KEYS[1])[1]
  if not id then
    return nil
  end

  -- This key is not in KEYS, because we only learn the ID here.
  local jobKey = ARGV[1] .. id

  -- This should always be true. If not, the ID is a leftover: it has already
  -- been removed from waiting, so go round again and try the next one.
  if redis.call('HGET', jobKey, 'state') == 'waiting' then
    redis.call('ZADD', KEYS[2], string.format('%.0f', now + leaseMs), id)
    redis.call('HSET', jobKey,
      'state', 'active',
      'leaseToken', token,
      'startedAt', string.format('%.0f', now))
    -- Counted now, not on failure, so a job that crashes its worker still
    -- uses up an attempt.
    redis.call('HINCRBY', jobKey, 'attemptsMade', 1)
    return redis.call('HGETALL', jobKey)
  end
end
