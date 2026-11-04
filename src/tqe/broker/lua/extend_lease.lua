-- extend_lease.lua: Batch lease extension with fencing and cancellation feedback
-- KEYS: [1=processing_key]
-- ARGV: [1=worker_id, 2=lease_duration_ms, 3=job_id_1, 4=token_1, 5=job_id_2, 6=token_2, ...]

local processing_key = KEYS[1]
local worker_id = ARGV[1]
local lease_duration_ms = tonumber(ARGV[2]) or 10000

local rtime = redis.call('TIME')
local now_sec = tonumber(rtime[1])
local now_ms = now_sec * 1000 + math.floor(tonumber(rtime[2]) / 1000)
local new_deadline = now_ms + lease_duration_ms

local results = {}

for i = 3, #ARGV, 2 do
    local job_id = ARGV[i]
    local token = ARGV[i+1]
    local job_key = "tqe:job:" .. job_id

    local in_processing = redis.call('ZSCORE', processing_key, job_id)
    if in_processing then
        local raw = redis.call('HMGET', job_key, 'lease_token', 'cancel_requested')
        local current_token = raw[1]
        local cancel_req = raw[2]

        if current_token == token then
            -- Fencing verified, update deadline in processing ZSET
            redis.call('ZADD', processing_key, new_deadline, job_id)
            if cancel_req == '1' then
                table.insert(results, "CANCEL_REQUESTED")
            else
                table.insert(results, "OK")
            end
        else
            table.insert(results, "LOST_LEASE")
        end
    else
        table.insert(results, "LOST_LEASE")
    end
end

return results
