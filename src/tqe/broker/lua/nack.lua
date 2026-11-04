-- nack.lua: Negative acknowledgement for failed job (retry with backoff or dead-letter)
-- KEYS: [1=processing_key, 2=delayed_key, 3=ready_key, 4=dlq_key, 5=job_key, 6=events_key]
-- ARGV: [1=job_id, 2=worker_id, 3=lease_token, 4=error_str, 5=traceback_str, 6=backoff_ms, 7=non_retryable, 8=terminal_ttl_seconds]

local processing_key = KEYS[1]
local delayed_key = KEYS[2]
local ready_key = KEYS[3]
local dlq_key = KEYS[4]
local job_key = KEYS[5]
local events_key = KEYS[6]

local job_id = ARGV[1]
local worker_id = ARGV[2]
local lease_token = ARGV[3]
local error_str = ARGV[4] or ""
local tb_str = ARGV[5] or ""
local backoff_ms = tonumber(ARGV[6]) or 0
local non_retryable = tonumber(ARGV[7]) or 0
local terminal_ttl = tonumber(ARGV[8]) or 86400

local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)

-- Fencing verification
local in_processing = redis.call('ZSCORE', processing_key, job_id)
if not in_processing then
    return {0, "NOT_PROCESSING"}
end

local current_token = redis.call('HGET', job_key, 'lease_token')
if current_token ~= lease_token then
    return {0, "STALE_LEASE"}
end

local raw = redis.call('HMGET', job_key, 'attempts', 'max_attempts', 'priority', 'queue', 'version')
local attempts = tonumber(raw[1]) or 1
local max_attempts = tonumber(raw[2]) or 3
local priority = tonumber(raw[3]) or 4
local queue = raw[4] or "default"
local version = (tonumber(raw[5]) or 1) + 1

-- Remove from processing
redis.call('ZREM', processing_key, job_id)

local PRIORITY_BASE = 100000000000000
local mkey = "tqe:metrics:" .. tostring(now_sec)

if non_retryable == 1 or attempts >= max_attempts then
    -- Send to DLQ
    redis.call('ZADD', dlq_key, now_ms, job_id)
    redis.call('HSET', job_key,
        'status', 'dead_letter',
        'failed_at', now_ms,
        'last_error', error_str,
        'traceback', tb_str,
        'version', version,
        'worker_id', '',
        'lease_token', ''
    )
    redis.call('EXPIRE', job_key, terminal_ttl)

    redis.call('HINCRBY', mkey, 'outcome:dead_letter', 1)
    redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':dead_letter', 1)
    redis.call('EXPIRE', mkey, 7200)

    redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
        'event_id', job_id .. ':dlq:' .. tostring(version),
        'job_id', job_id,
        'event_type', 'dead_lettered',
        'version', tostring(version),
        'worker_id', worker_id,
        'timestamp', tostring(now_ms),
        'error', error_str,
        'traceback', tb_str,
        'attempts', tostring(attempts)
    )

    return {1, "DEAD_LETTER"}
else
    -- Schedule retry
    redis.call('HSET', job_key,
        'status', 'queued',
        'last_error', error_str,
        'traceback', tb_str,
        'worker_id', '',
        'lease_token', '',
        'version', version
    )

    if backoff_ms <= 0 then
        local score = priority * PRIORITY_BASE + now_ms
        redis.call('ZADD', ready_key, score, job_id)
    else
        local ready_at = now_ms + backoff_ms
        redis.call('ZADD', delayed_key, ready_at, job_id)
    end

    redis.call('HINCRBY', mkey, 'outcome:failed_retry', 1)
    redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':failed_retry', 1)
    redis.call('EXPIRE', mkey, 7200)

    redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
        'event_id', job_id .. ':rtry:' .. tostring(version),
        'job_id', job_id,
        'event_type', 'retry',
        'version', tostring(version),
        'worker_id', worker_id,
        'timestamp', tostring(now_ms),
        'error', error_str,
        'attempts', tostring(attempts),
        'backoff_ms', tostring(backoff_ms)
    )

    return {1, "RETRY"}
end
