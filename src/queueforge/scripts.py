"""The Lua scripts that change jobs inside Redis.

Redis runs a script as one action, so nothing else can happen halfway through. We use one
wherever a change depends on a check, such as "only if I am the one who removed the id".
MULTI/EXEC also groups commands, but it cannot do "if" in the middle.

Every key comes in through KEYS, and none is built inside a script, for two reasons:
Redis expects scripts to declare the keys they use (Redis Cluster needs this to send the
script to the right server), and our key names stay in one place, keys.py.
"""

# Create a job, unless this idempotency key was already used. Saving the key and the job
# in one action means the key can never point to a job that was not created.
ENQUEUE_ONCE = """
local idempotency_key, job_hash, waiting_list, delayed_set = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local job_id, window_seconds, run_at = ARGV[1], ARGV[2], ARGV[3]

-- NX: only if the key does not exist yet. EX: forget it after this many seconds.
if not redis.call("SET", idempotency_key, job_id, "NX", "EX", window_seconds) then
    return redis.call("GET", idempotency_key)
end
-- From the 4th argument on, ARGV holds the job fields: name, value, name, value...
redis.call("HSET", job_hash, unpack(ARGV, 4))
if run_at ~= "" then
    redis.call("ZADD", delayed_set, run_at, job_id)
else
    redis.call("LPUSH", waiting_list, job_id)
end
return job_id
"""

# A dead job gets a fresh start. If several people requeue it at once, only one succeeds.
REQUEUE_DEAD = """
local dead_list, job_hash, waiting_list = KEYS[1], KEYS[2], KEYS[3]
local job_id, now = ARGV[1], ARGV[2]

-- 0 means remove every copy of the id
if redis.call("LREM", dead_list, 0, job_id) == 0 then
    return 0
end
redis.call("HSET", job_hash,
    "status", "waiting", "attempts", 0, "run_at", "", "updated_at", now)
redis.call("LPUSH", waiting_list, job_id)
return 1
"""

# A delayed job is due. Every worker runs a scheduler, and only one may queue the job.
# The caller finds the due ids first and runs this once per job, because the script could
# not declare the job's key if it looked up the ids itself.
MOVE_DUE_JOB = """
local delayed_set, job_hash, waiting_list = KEYS[1], KEYS[2], KEYS[3]
local job_id, now = ARGV[1], ARGV[2]

if redis.call("ZREM", delayed_set, job_id) == 0 then
    return 0
end
redis.call("HSET", job_hash, "status", "waiting", "updated_at", now)
redis.call("LPUSH", waiting_list, job_id)
return 1
"""

# A worker starts a job it took, and gets a lease on it.
START_JOB = """
local processing_list, leases, job_hash = KEYS[1], KEYS[2], KEYS[3]
local job_id, token, deadline, now = ARGV[1], ARGV[2], ARGV[3], ARGV[4]

-- If the worker froze after taking the job, the reaper may have given it away already
if not redis.call("LPOS", processing_list, job_id) then
    return 0
end
redis.call("ZADD", leases, deadline, job_id)
redis.call("HSET", job_hash, "status", "processing", "lease_token", token, "updated_at", now)
return 1
"""

# A worker is still busy, so it moves its deadline forward.
RENEW_LEASE = """
local leases, job_hash = KEYS[1], KEYS[2]
local job_id, token, deadline = ARGV[1], ARGV[2], ARGV[3]

if redis.call("HGET", job_hash, "lease_token") ~= token then
    return 0
end
redis.call("ZADD", leases, deadline, job_id)
return 1
"""

# A worker finished a job. The token proves the job is still its own: a worker that was too
# slow and lost its lease must not overwrite the work of the one that took over.
FINISH_JOB = """
local processing_list, leases, job_hash, destination = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local job_id, token, status, run_at = ARGV[1], ARGV[2], ARGV[3], ARGV[4]

if redis.call("HGET", job_hash, "lease_token") ~= token then
    return 0
end
redis.call("LREM", processing_list, 1, job_id)
redis.call("ZREM", leases, job_id)
-- From the 5th argument on, ARGV holds the job fields to save: name, value, name, value...
redis.call("HSET", job_hash, "status", status, "lease_token", "", unpack(ARGV, 5))

if status == "retrying" then
    redis.call("ZADD", destination, run_at, job_id)
elseif status == "dead" then
    redis.call("LPUSH", destination, job_id)
else
    redis.call("INCR", destination)
end
return 1
"""

# A lease ran out, so the worker is presumed dead. Queue the job again, or give up if it
# has no attempts left. Otherwise a job that crashes its worker would do so forever.
REAP_JOB = """
local processing_list, leases, job_hash = KEYS[1], KEYS[2], KEYS[3]
local waiting_list, dead_list = KEYS[4], KEYS[5]
local job_id, now, error_text = ARGV[1], ARGV[2], ARGV[3]

-- Check again: the worker may have renewed, or another reaper may have been faster
local deadline = redis.call("ZSCORE", leases, job_id)
if not deadline or tonumber(deadline) > tonumber(now) then
    return "skipped"
end
redis.call("ZREM", leases, job_id)
if redis.call("LREM", processing_list, 1, job_id) == 0
        or redis.call("EXISTS", job_hash) == 0 then
    return "skipped"
end

local attempts = redis.call("HINCRBY", job_hash, "attempts", 1)
local status, list = "waiting", waiting_list
if attempts >= tonumber(redis.call("HGET", job_hash, "max_attempts")) then
    status, list = "dead", dead_list
end
-- Clearing the token makes Redis refuse anything the old worker still sends
redis.call("HSET", job_hash,
    "status", status, "lease_token", "", "last_error", error_text, "updated_at", now)
redis.call("LPUSH", list, job_id)
return status
"""
