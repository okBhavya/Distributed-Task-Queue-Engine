-- reap_expired.lua: Reaps jobs with expired worker leases (redelivers or moves to DLQ)
-- KEYS: [1=processing_key, 2=ready_key, 3=dlq_key, 4=events_key]
-- ARGV: [1=limit, 2=grace_ms, 3=terminal_ttl_seconds]

local processing_key = KEYS[1]
local ready_key = KEYS[2]
local dlq_key = KEYS[3]
local events_key = KEYS[4]

local limit = tonumber(ARGV[1]) or 100
if limit < 1 then limit = 1 end
if limit > 500 then limit = 500 end
local grace_ms = tonumber(ARGV[2]) or 0
local terminal_ttl = tonumber(ARGV[3]) or 86400

local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)

local threshold = now_ms - grace_ms
local expired_ids = redis.call('ZRANGEBYSCORE', processing_key, 0, threshold, 'LIMIT', 0, limit)
local reaped = 0
local PRIORITY_BASE = 100000000000000
local mkey = "tqe:metrics:" .. tostring(now_sec)

for i = 1, #expired_ids do
    local job_id = expired_ids[i]
    local job_key = "tqe:job:" .. job_id

    redis.call('ZREM', processing_key, job_id)

    local raw = redis.call('HMGET', job_key, 'attempts', 'max_attempts', 'priority', 'queue', 'version', 'worker_id')
    local attempts = tonumber(raw[1]) or 1
    local max_attempts = tonumber(raw[2]) or 3
    local priority = tonumber(raw[3]) or 4
    local queue = raw[4] or "default"
    local version = (tonumber(raw[5]) or 1) + 1
    local prev_worker_id = raw[6] or ""

    if attempts >= max_attempts then
        -- Exhausted attempts: send to DLQ
        redis.call('ZADD', dlq_key, now_ms, job_id)
        redis.call('HSET', job_key,
            'status', 'dead_letter',
            'failed_at', now_ms,
            'last_error', 'Lease expired: worker dead or unresponsive',
            'worker_id', '',
            'lease_token', '',
            'version', version
        )
        redis.call('EXPIRE', job_key, terminal_ttl)

        redis.call('HINCRBY', mkey, 'outcome:reaped_dlq', 1)
        redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':dead_letter', 1)

        redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
            'event_id', job_id .. ':rpd:' .. tostring(version),
            'job_id', job_id,
            'event_type', 'dead_lettered',
            'version', tostring(version),
            'worker_id', prev_worker_id,
            'timestamp', tostring(now_ms),
            'error', 'Lease expired: worker dead or unresponsive',
            'attempts', tostring(attempts)
        )
    else
        -- Redeliver to ready queue
        local score = priority * PRIORITY_BASE + now_ms
        redis.call('ZADD', ready_key, score, job_id)
        redis.call('HSET', job_key,
            'status', 'queued',
            'worker_id', '',
            'lease_token', '',
            'version', version
        )

        redis.call('HINCRBY', mkey, 'outcome:reaped_retry', 1)
        redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':reaped_retry', 1)

        redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
            'event_id', job_id .. ':rpr:' .. tostring(version),
            'job_id', job_id,
            'event_type', 'reaped',
            'version', tostring(version),
            'worker_id', prev_worker_id,
            'timestamp', tostring(now_ms),
            'attempts', tostring(attempts)
        )
    end

    reaped = reaped + 1
end

if reaped > 0 then
    redis.call('EXPIRE', mkey, 7200)
end

return reaped
