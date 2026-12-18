-- KEYS: 3
-- Moves delayed and failed jobs to waiting once they are due.
--
-- KEYS[1] waiting   KEYS[2] delayed   KEYS[3] failed
-- ARGV[1] start of every job key in this queue, "qf:{project:queue}:job:"
-- ARGV[2] most jobs to take from each of delayed and failed
--
-- Returns how many jobs were moved.

local PRIORITY_STEP = 1e13 -- must match enqueue.lua

-- TIME returns seconds, and microseconds within that second.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

local moved = 0

local function promoteDue(collection, expectedState)
  -- The score in both collections is when the job is due.
  local ids = redis.call('ZRANGEBYSCORE', collection, '-inf', string.format('%.0f', now), 'LIMIT', 0, ARGV[2])
  for _, id in ipairs(ids) do
    local jobKey = ARGV[1] .. id -- Not in KEYS: we only learn the ID here.
    local job = redis.call('HMGET', jobKey, 'state', 'priority', 'runAt')

    redis.call('ZREM', collection, id)

    -- This should always be true. If not, the ID was a leftover, now removed.
    if job[1] == expectedState then
      -- Uses runAt, not now, so jobs promoted together keep their order.
      local score = tonumber(job[2]) * PRIORITY_STEP + tonumber(job[3])
      redis.call('HSET', jobKey, 'state', 'waiting')
      redis.call('ZADD', KEYS[1], string.format('%.0f', score), id)
      moved = moved + 1
    end
  end
end

promoteDue(KEYS[2], 'delayed')
promoteDue(KEYS[3], 'failed')
return moved
