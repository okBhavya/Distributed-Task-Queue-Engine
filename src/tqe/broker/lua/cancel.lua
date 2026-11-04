-- cancel.lua: Cancel a job from ready/delayed or flag for cooperative cancellation in processing
-- KEYS: [1=ready_key, 2=delayed_key, 3=processing_key, 4=job_key, 5=events_key]
-- ARGV: [1=job_id, 2=terminal_ttl_seconds]

local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local processing_key = KEYS[3]
local job_key = KEYS[4]
local events_key = KEYS[5]

local job_id = ARGV[1]
local terminal_ttl = tonumber(ARGV[2]) or 86400

local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)

if redis.call('EXISTS', job_key) == 0 then
    return {0, "NOT_FOUND"}
end

local raw = redis.call('HMGET', job_key, 'status', 'version', 'queue')
local current_status = raw[1]
local version = (tonumber(raw[2]) or 1) + 1
local queue = raw[3] or "default"

if current_status == 'completed' or current_status == 'cancelled' or current_status == 'dead_letter' then
    return {0, "ALREADY_TERMINAL"}
end

-- If running, flag cooperative cancel
if current_status == 'running' or redis.call('ZSCORE', processing_key, job_id) then
    redis.call('HSET', job_key, 'cancel_requested', '1')
    return {1, "CANCEL_REQUESTED"}
end

-- Otherwise remove from ready or delayed
redis.call('ZREM', ready_key, job_id)
redis.call('ZREM', delayed_key, job_id)

redis.call('HSET', job_key,
    'status', 'cancelled',
    'completed_at', now_ms,
    'version', version
)
redis.call('EXPIRE', job_key, terminal_ttl)

local mkey = "tqe:metrics:" .. tostring(now_sec)
redis.call('HINCRBY', mkey, 'outcome:cancelled', 1)
redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':cancelled', 1)
redis.call('EXPIRE', mkey, 7200)

redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
    'event_id', job_id .. ':cnl:' .. tostring(version),
    'job_id', job_id,
    'event_type', 'cancelled',
    'version', tostring(version),
    'timestamp', tostring(now_ms),
    'queue', queue
)

return {1, "CANCELLED"}
