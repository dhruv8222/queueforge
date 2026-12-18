-- KEYS: 4
-- Creates a job, or returns the existing one if the idempotency key was used.
--
-- KEYS[1] job hash   KEYS[2] waiting   KEYS[3] delayed   KEYS[4] idempotency key
-- ARGV[1] job ID
-- ARGV[2] priority
-- ARGV[3] delayMs
-- ARGV[4] "1" if the client sent an idempotency key, otherwise "0"
-- ARGV[5] start of every job key in this queue, "qf:{project:queue}:job:"
-- ARGV[6...] the other hash fields: name, value, name, value, ...
--
-- Returns { 1 if created or 0 if not, the job hash as a flat list }.

local IDEMPOTENCY_SECONDS = 86400 -- 24 hours
local PRIORITY_STEP = 1e13        -- bigger than any timestamp in ms

local id = ARGV[1]
local priority = tonumber(ARGV[2])
local delayMs = tonumber(ARGV[3])
local hasIdempotencyKey = ARGV[4] == '1'

if hasIdempotencyKey then
  -- GET then SET is safe here: nothing else runs until this script ends.
  local existingId = redis.call('GET', KEYS[4])
  if existingId then
    -- This key is not in KEYS, because we only learn the ID here.
    -- See "key names and storage" in docs/DESIGN.md.
    local existing = redis.call('HGETALL', ARGV[5] .. existingId)
    if #existing > 0 then
      return { 0, existing }
    end
    -- That job's record was deleted, so carry on and create a new job.
  end
  redis.call('SET', KEYS[4], id, 'EX', IDEMPOTENCY_SECONDS)
end

-- TIME returns seconds, and microseconds within that second.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local runAt = now + delayMs

local state = 'waiting'
local collection = KEYS[2]
local score = priority * PRIORITY_STEP + runAt -- lowest score is claimed first
if delayMs > 0 then
  state = 'delayed'
  collection = KEYS[3]
  score = runAt
end

-- '%.0f' writes every digit. Lua's default can produce text like 5.0001e+13.
redis.call('HSET', KEYS[1],
  'id', id,
  'priority', ARGV[2],
  'state', state,
  'createdAt', string.format('%.0f', now),
  'runAt', string.format('%.0f', runAt),
  unpack(ARGV, 6))
redis.call('ZADD', collection, string.format('%.0f', score), id)

return { 1, redis.call('HGETALL', KEYS[1]) }
