-- claim.lua: Atomically claim a batch of ready jobs for a worker
-- KEYS: [1=ready_key, 2=processing_key, 3=events_key]
-- ARGV: [1=worker_id, 2=count, 3=lease_duration_ms]

local ready_key = KEYS[1]
local processing_key = KEYS[2]
local events_key = KEYS[3]

local worker_id = ARGV[1]
local count = tonumber(ARGV[2]) or 1
if count < 1 then count = 1 end
if count > 100 then count = 100 end
local lease_duration_ms = tonumber(ARGV[3]) or 10000

local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)
local lease_deadline = now_ms + lease_duration_ms

local popped = redis.call('ZPOPMIN', ready_key, count)
local claimed = {}

local mkey = "tqe:metrics:" .. tostring(now_sec)

for i = 1, #popped, 2 do
    local job_id = popped[i]
    local job_key = "tqe:job:" .. job_id

    local exists = redis.call('EXISTS', job_key)
    if exists == 1 then
        local raw = redis.call('HMGET', job_key, 'task', 'payload', 'queue', 'priority', 'max_attempts', 'timeout_seconds', 'attempts', 'version', 'enqueued_at', 'status')
        local status = raw[10]

        if status == 'queued' then
            local task = raw[1]
            local payload = raw[2]
            local queue = raw[3]
            local priority = tonumber(raw[4]) or 4
            local max_attempts = tonumber(raw[5]) or 3
            local timeout_sec = tonumber(raw[6]) or 60.0
            local attempts = (tonumber(raw[7]) or 0) + 1
            local version = (tonumber(raw[8]) or 1) + 1
            local enqueued_at = tonumber(raw[9]) or now_ms

            local lease_token = worker_id .. ":" .. tostring(attempts) .. ":" .. tostring(now_ms)

            -- Add to processing ZSET
            redis.call('ZADD', processing_key, lease_deadline, job_id)

            -- Update job hash
            redis.call('HSET', job_key,
                'status', 'running',
                'worker_id', worker_id,
                'lease_token', lease_token,
                'started_at', now_ms,
                'attempts', attempts,
                'version', version
            )

            -- Record metrics and wait latency histogram
            local wait_ms = now_ms - enqueued_at
            local bucket
            if wait_ms < 5 then bucket = "<5ms"
            elseif wait_ms < 10 then bucket = "<10ms"
            elseif wait_ms < 25 then bucket = "<25ms"
            elseif wait_ms < 50 then bucket = "<50ms"
            elseif wait_ms < 100 then bucket = "<100ms"
            elseif wait_ms < 250 then bucket = "<250ms"
            elseif wait_ms < 500 then bucket = "<500ms"
            elseif wait_ms < 1000 then bucket = "<1s"
            elseif wait_ms < 5000 then bucket = "<5s"
            else bucket = ">=5s" end

            redis.call('HINCRBY', mkey, 'outcome:claimed', 1)
            redis.call('HINCRBY', mkey, 'queue:' .. queue .. ':claimed', 1)
            redis.call('HINCRBY', mkey, 'wait_hist:' .. bucket, 1)

            -- Emit claimed event
            redis.call('XADD', events_key, 'MAXLEN', '~', 100000, '*',
                'event_id', job_id .. ':clm:' .. tostring(version),
                'job_id', job_id,
                'event_type', 'claimed',
                'version', tostring(version),
                'worker_id', worker_id,
                'timestamp', tostring(now_ms),
                'attempts', tostring(attempts)
            )

            -- Append to claimed return list:
            -- [id, task, payload, queue, priority, max_attempts, timeout_sec, attempts, lease_token, version]
            table.insert(claimed, {
                job_id, task, payload, queue, priority, max_attempts, timeout_sec, attempts, lease_token, version
            })
        end
    end
end

redis.call('EXPIRE', mkey, 7200)
return claimed
