-- enqueue.lua: Atomically enqueue a new or retry job into ready or delayed ZSET
-- KEYS: [1=ready_key, 2=delayed_key, 3=dlq_key, 4=processing_key, 5=job_key, 6=events_key, 7=queues_key]
-- ARGV: [1=job_id, 2=queue, 3=priority, 4=max_attempts, 5=timeout_sec, 6=delay_sec, 7=run_at_ms, 8=payload_json, 9=task_name, 10=version]

local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local dlq_key = KEYS[3]
local processing_key = KEYS[4]
local job_key = KEYS[5]
local events_key = KEYS[6]
local queues_key = KEYS[7]

local job_id = ARGV[1]
local queue = ARGV[2]
local priority = tonumber(ARGV[3]) or 4
local max_attempts = tonumber(ARGV[4]) or 3
local timeout_sec = tonumber(ARGV[5]) or 60.0
local delay_sec = tonumber(ARGV[6]) or 0.0
local run_at_ms = tonumber(ARGV[7]) or 0
local payload = ARGV[8] or "{}"
local task_name = ARGV[9]
local version = tonumber(ARGV[10]) or 1

-- Time from Redis
local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)

-- Check if job already exists in an active state (idempotency check)
if redis.call('EXISTS', job_key) == 1 then
    local status = redis.call('HGET', job_key, 'status')
    if status == 'queued' or status == 'running' then
        return {0, "ALREADY_EXISTS"}
    end
end

-- Track active queue name
redis.call('SADD', queues_key, queue)

local PRIORITY_BASE = 100000000000000 -- 10^14

local is_delayed = false
local ready_at = 0
if delay_sec > 0 then
    is_delayed = true
    ready_at = now_ms + math.floor(delay_sec * 1000)
elseif run_at_ms > now_ms then
    is_delayed = true
    ready_at = run_at_ms
end

if is_delayed then
    redis.call('ZADD', delayed_key, ready_at, job_id)
else
    local score = priority * PRIORITY_BASE + now_ms
    redis.call('ZADD', ready_key, score, job_id)
end

-- Write / Update Job Hash
redis.call('HSET', job_key,
    'id', job_id,
    'task', task_name,
    'payload', payload,
    'queue', queue,
    'priority', priority,
    'max_attempts', max_attempts,
    'timeout_seconds', tostring(timeout_sec),
    'status', 'queued',
    'attempts', 0,
    'version', version,
    'created_at', now_ms,
    'enqueued_at', now_ms
)
redis.call('PERSIST', job_key)

-- Emit event into events stream
redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
    'event_id', job_id .. ':enq:' .. tostring(version),
    'job_id', job_id,
    'event_type', 'enqueued',
    'version', tostring(version),
    'timestamp', tostring(now_ms),
    'queue', queue,
    'priority', tostring(priority)
)

-- Record per-second metrics
local mkey = "tqe:metrics:" .. tostring(now_sec)
redis.call('HINCRBY', mkey, 'outcome:enqueued', 1)
redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':enqueued', 1)
redis.call('HINCRBY', mkey, 'priority:' .. tostring(priority) .. ':enqueued', 1)
redis.call('EXPIRE', mkey, 7200)

return {1, "OK"}
