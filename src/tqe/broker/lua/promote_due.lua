-- promote_due.lua: Move due scheduled/delayed jobs into ready queue
-- KEYS: [1=delayed_key, 2=ready_key, 3=events_key]
-- ARGV: [1=limit]

local delayed_key = KEYS[1]
local ready_key = KEYS[2]
local events_key = KEYS[3]

local limit = tonumber(ARGV[1]) or 200
if limit < 1 then limit = 1 end
if limit > 500 then limit = 500 end

local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)

local due_ids = redis.call('ZRANGEBYSCORE', delayed_key, 0, now_ms, 'LIMIT', 0, limit)
local promoted = 0
local PRIORITY_BASE = 100000000000000
local mkey = "tqe:metrics:" .. tostring(now_sec)

for i = 1, #due_ids do
    local job_id = due_ids[i]
    local job_key = "tqe:job:" .. job_id

    redis.call('ZREM', delayed_key, job_id)

    local raw = redis.call('HMGET', job_key, 'priority', 'version', 'queue')
    local priority = tonumber(raw[1]) or 4
    local version = (tonumber(raw[2]) or 1) + 1
    local queue = raw[3] or "default"

    local score = priority * PRIORITY_BASE + now_ms
    redis.call('ZADD', ready_key, score, job_id)

    redis.call('HSET', job_key,
        'status', 'queued',
        'enqueued_at', now_ms,
        'version', version
    )

    redis.call('HINCRBY', mkey, 'outcome:promoted', 1)
    redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':promoted', 1)

    redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
        'event_id', job_id .. ':prm:' .. tostring(version),
        'job_id', job_id,
        'event_type', 'enqueued',
        'version', tostring(version),
        'timestamp', tostring(now_ms),
        'queue', queue,
        'priority', tostring(priority)
    )

    promoted = promoted + 1
end

if promoted > 0 then
    redis.call('EXPIRE', mkey, 7200)
end

return promoted
