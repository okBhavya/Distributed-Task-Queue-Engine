-- release.lua: Graceful shutdown release of an in-flight job without burning an attempt
-- KEYS: [1=processing_key, 2=ready_key, 3=job_key, 4=events_key]
-- ARGV: [1=job_id, 2=worker_id, 3=lease_token]

local processing_key = KEYS[1]
local ready_key = KEYS[2]
local job_key = KEYS[3]
local events_key = KEYS[4]

local job_id = ARGV[1]
local worker_id = ARGV[2]
local lease_token = ARGV[3]

local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)

-- Fencing check
local in_processing = redis.call('ZSCORE', processing_key, job_id)
if not in_processing then
    return {0, "NOT_PROCESSING"}
end

local current_token = redis.call('HGET', job_key, 'lease_token')
if current_token ~= lease_token then
    return {0, "STALE_LEASE"}
end

local raw = redis.call('HMGET', job_key, 'attempts', 'priority', 'version', 'queue')
local attempts = tonumber(raw[1]) or 1
local priority = tonumber(raw[2]) or 4
local version = (tonumber(raw[3]) or 1) + 1
local queue = raw[4] or "default"

-- Roll back attempt count
if attempts > 0 then
    attempts = attempts - 1
end

-- Remove from processing
redis.call('ZREM', processing_key, job_id)

-- Re-enqueue into ready ZSET with original priority and current time
local PRIORITY_BASE = 100000000000000
local score = priority * PRIORITY_BASE + now_ms
redis.call('ZADD', ready_key, score, job_id)

-- Update job hash
redis.call('HSET', job_key,
    'status', 'queued',
    'worker_id', '',
    'lease_token', '',
    'attempts', attempts,
    'version', version
)

local mkey = "tqe:metrics:" .. tostring(now_sec)
redis.call('HINCRBY', mkey, 'outcome:released', 1)
redis.call('EXPIRE', mkey, 7200)

redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
    'event_id', job_id .. ':rel:' .. tostring(version),
    'job_id', job_id,
    'event_type', 'enqueued',
    'version', tostring(version),
    'worker_id', worker_id,
    'timestamp', tostring(now_ms),
    'attempts', tostring(attempts)
)

return {1, "OK"}
