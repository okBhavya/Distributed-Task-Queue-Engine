-- requeue_dlq.lua: Requeue a job from the DLQ back to ready queue
-- KEYS: [1=dlq_key, 2=ready_key, 3=job_key, 4=events_key]
-- ARGV: [1=job_id, 2=reset_attempts]

local dlq_key = KEYS[1]
local ready_key = KEYS[2]
local job_key = KEYS[3]
local events_key = KEYS[4]

local job_id = ARGV[1]
local reset_attempts = tonumber(ARGV[2]) or 1

local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)

local in_dlq = redis.call('ZSCORE', dlq_key, job_id)
if not in_dlq then
    return {0, "NOT_IN_DLQ"}
end

redis.call('ZREM', dlq_key, job_id)

local raw = redis.call('HMGET', job_key, 'priority', 'version', 'attempts', 'queue')
local priority = tonumber(raw[1]) or 4
local version = (tonumber(raw[2]) or 1) + 1
local attempts = tonumber(raw[3]) or 0
local queue = raw[4] or "default"

if reset_attempts == 1 then
    attempts = 0
end

local PRIORITY_BASE = 100000000000000
local score = priority * PRIORITY_BASE + now_ms
redis.call('ZADD', ready_key, score, job_id)

redis.call('HSET', job_key,
    'status', 'queued',
    'attempts', attempts,
    'last_error', '',
    'traceback', '',
    'worker_id', '',
    'lease_token', '',
    'enqueued_at', now_ms,
    'version', version
)
redis.call('PERSIST', job_key)

local mkey = "tqe:metrics:" .. tostring(now_sec)
redis.call('HINCRBY', mkey, 'outcome:requeued', 1)
redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':requeued', 1)
redis.call('EXPIRE', mkey, 7200)

redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
    'event_id', job_id .. ':rq:' .. tostring(version),
    'job_id', job_id,
    'event_type', 'requeued',
    'version', tostring(version),
    'timestamp', tostring(now_ms),
    'queue', queue,
    'priority', tostring(priority)
)

return {1, "OK"}
