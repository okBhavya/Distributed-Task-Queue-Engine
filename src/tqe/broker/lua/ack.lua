-- ack.lua: Acknowledge successful job completion with lease fencing
-- KEYS: [1=processing_key, 2=job_key, 3=events_key]
-- ARGV: [1=job_id, 2=worker_id, 3=lease_token, 4=result_json, 5=terminal_ttl_seconds]

local processing_key = KEYS[1]
local job_key = KEYS[2]
local events_key = KEYS[3]

local job_id = ARGV[1]
local worker_id = ARGV[2]
local lease_token = ARGV[3]
local result_json = ARGV[4] or "{}"
local terminal_ttl = tonumber(ARGV[5]) or 86400

local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)

-- Verify job is currently in processing
local in_processing = redis.call('ZSCORE', processing_key, job_id)
if not in_processing then
    return {0, "NOT_PROCESSING"}
end

-- Verify lease token fencing
local current_token = redis.call('HGET', job_key, 'lease_token')
if current_token ~= lease_token then
    return {0, "STALE_LEASE"}
end

local raw = redis.call('HMGET', job_key, 'version', 'started_at', 'queue', 'priority')
local version = (tonumber(raw[1]) or 1) + 1
local started_at = tonumber(raw[2]) or now_ms
local queue = raw[3] or "default"
local priority = tonumber(raw[4]) or 4

-- Remove from processing
redis.call('ZREM', processing_key, job_id)

-- Mark terminal in job hash and set TTL
redis.call('HSET', job_key,
    'status', 'completed',
    'completed_at', now_ms,
    'result', result_json,
    'version', version
)
redis.call('EXPIRE', job_key, terminal_ttl)

-- Record run time metrics and histogram
local run_ms = now_ms - started_at
local bucket
if run_ms < 10 then bucket = "<10ms"
elseif run_ms < 50 then bucket = "<50ms"
elseif run_ms < 100 then bucket = "<100ms"
elseif run_ms < 250 then bucket = "<250ms"
elseif run_ms < 500 then bucket = "<500ms"
elseif run_ms < 1000 then bucket = "<1s"
elseif run_ms < 5000 then bucket = "<5s"
elseif run_ms < 10000 then bucket = "<10s"
else bucket = ">=10s" end

local mkey = "tqe:metrics:" .. tostring(now_sec)
redis.call('HINCRBY', mkey, 'outcome:completed', 1)
redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':completed', 1)
redis.call('HINCRBY', mkey, 'run_hist:' .. bucket, 1)
redis.call('EXPIRE', mkey, 7200)

-- Emit completed event
redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
    'event_id', job_id .. ':ack:' .. tostring(version),
    'job_id', job_id,
    'event_type', 'completed',
    'version', tostring(version),
    'worker_id', worker_id,
    'timestamp', tostring(now_ms),
    'result', result_json
)

return {1, "OK"}
