"""Everything that reads or changes jobs in Redis."""

import json
import time
import uuid
from typing import Any

import redis

from queueforge import keys
from queueforge.models import DeadJobs, Job, JobStatus

# Redis runs a Lua script as one action, so nothing else can happen halfway through.
# We need that here because the script makes a decision: only the caller whose LREM really
# removes the id may queue the job. MULTI/EXEC cannot do "if" in the middle.
#
# Every key comes in through KEYS, and none is built inside the script, for two reasons:
# Redis expects scripts to declare the keys they use (Redis Cluster needs this to send the
# script to the right server), and our key names stay in one place, keys.py.
REQUEUE_DEAD_SCRIPT = """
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


def enqueue(
    client: redis.Redis, job_type: str, payload: dict[str, Any], max_attempts: int
) -> Job:
    """Save a new job and put its id in the waiting list."""
    now = time.time()
    job = Job(
        id=str(uuid.uuid4()),
        type=job_type,
        payload=payload,
        status=JobStatus.WAITING,
        attempts=0,
        max_attempts=max_attempts,
        last_error=None,
        created_at=now,
        updated_at=now,
        run_at=None,
    )

    # transaction=True wraps both commands in MULTI/EXEC, so no other program
    # can see a job that is saved but not queued, or queued but not saved.
    with client.pipeline(transaction=True) as pipe:
        pipe.hset(keys.job_key(job.id), mapping=_to_hash(job))
        # Push on the left. Workers take from the right, so the oldest job runs first.
        pipe.lpush(keys.WAITING, job.id)
        pipe.execute()
    return job


def get_job(client: redis.Redis, job_id: str) -> Job | None:
    """Load one job, or None if it does not exist."""
    data = client.hgetall(keys.job_key(job_id))
    # Redis returns an empty hash, not an error, for a missing key
    if not data:
        return None
    return _from_hash(data)


def take_job(client: redis.Redis, wait_seconds: float) -> str | None:
    """Move the oldest waiting id to the processing list, or return None if none arrives."""
    # One atomic move, so the id is always in one of the two lists, even if we crash
    return client.blmove(
        keys.WAITING, keys.PROCESSING, wait_seconds, src="RIGHT", dest="LEFT"
    )


def mark_processing(client: redis.Redis, job_id: str) -> None:
    """Record that a worker has started this job."""
    client.hset(
        keys.job_key(job_id),
        mapping={"status": JobStatus.PROCESSING.value, "updated_at": time.time()},
    )


def mark_done(client: redis.Redis, job_id: str, result_json: str) -> None:
    """Record success and save the result."""
    # One transaction, so a finished job is never left in the processing list
    with client.pipeline(transaction=True) as pipe:
        pipe.hset(
            keys.job_key(job_id),
            mapping={
                "status": JobStatus.DONE.value,
                "result": result_json,
                "updated_at": time.time(),
            },
        )
        pipe.lrem(keys.PROCESSING, 1, job_id)
        pipe.execute()


def mark_dead(client: redis.Redis, job_id: str, attempts: int, error: str) -> None:
    """Record that the job failed for good, and add it to the dead letter list."""
    # One transaction, so the job moves from processing to dead with no gap
    with client.pipeline(transaction=True) as pipe:
        pipe.hset(
            keys.job_key(job_id),
            mapping={
                "status": JobStatus.DEAD.value,
                "attempts": attempts,
                "last_error": error,
                "updated_at": time.time(),
            },
        )
        pipe.lpush(keys.DEAD, job_id)
        pipe.lrem(keys.PROCESSING, 1, job_id)
        pipe.execute()


def list_dead(client: redis.Redis, limit: int, offset: int) -> DeadJobs:
    """Return one page of dead jobs, newest first, and how many there are in all."""
    with client.pipeline(transaction=True) as pipe:
        pipe.llen(keys.DEAD)
        # Both ends of a Redis range are included, so subtract 1
        pipe.lrange(keys.DEAD, offset, offset + limit - 1)
        total, job_ids = pipe.execute()

    # Fetch all the jobs in one round trip instead of one request per job
    with client.pipeline(transaction=False) as pipe:
        for job_id in job_ids:
            pipe.hgetall(keys.job_key(job_id))
        jobs = [_from_hash(data) for data in pipe.execute() if data]
    return DeadJobs(total=total, jobs=jobs)


def requeue_dead(client: redis.Redis, job_id: str) -> bool:
    """Give a dead job a fresh start. Returns False if it is not in the dead list."""
    script_keys = [keys.DEAD, keys.job_key(job_id), keys.WAITING]
    moved = client.eval(
        REQUEUE_DEAD_SCRIPT, len(script_keys), *script_keys, job_id, time.time()
    )
    return moved == 1


def schedule_retry(
    client: redis.Redis, job_id: str, attempts: int, error: str, run_at: float
) -> None:
    """Record a failure and park the job until run_at (unix time)."""
    # One transaction, so the job moves from processing to delayed with no gap
    with client.pipeline(transaction=True) as pipe:
        pipe.hset(
            keys.job_key(job_id),
            mapping={
                "status": JobStatus.RETRYING.value,
                "attempts": attempts,
                "last_error": error,
                "run_at": run_at,
                "updated_at": time.time(),
            },
        )
        # A sorted set ordered by time makes "which jobs are due?" a quick lookup
        pipe.zadd(keys.DELAYED, {job_id: run_at})
        pipe.lrem(keys.PROCESSING, 1, job_id)
        pipe.execute()


def move_due_retries(client: redis.Redis) -> list[str]:
    """Move retries whose time has come back to the waiting list. Returns the moved ids.

    TEMPORARY: step 6 replaces this with a scheduler that moves each job in one atomic
    action. Here, a crash between the zrem and the transaction below would lose the retry.
    """
    moved = []
    for job_id in client.zrangebyscore(keys.DELAYED, "-inf", time.time()):
        # zrem returns 1 only for the worker that really removed the id, so when
        # several workers see the same due job, only one of them queues it
        if client.zrem(keys.DELAYED, job_id) == 0:
            continue
        with client.pipeline(transaction=True) as pipe:
            pipe.hset(
                keys.job_key(job_id),
                mapping={"status": JobStatus.WAITING.value, "updated_at": time.time()},
            )
            pipe.lpush(keys.WAITING, job_id)
            pipe.execute()
        moved.append(job_id)
    return moved


def drop_missing_job(client: redis.Redis, job_id: str) -> None:
    """Remove an id whose job data no longer exists."""
    client.lrem(keys.PROCESSING, 1, job_id)


def result_to_json(result: Any) -> str:
    """Turn a handler's result into JSON text. Raises if it cannot be valid JSON."""
    return json.dumps(result, allow_nan=False)


def _to_hash(job: Job) -> dict[str, str | int | float]:
    """Redis hashes hold only flat text, so payload becomes JSON and None becomes ""."""
    data = job.model_dump()
    data["payload"] = json.dumps(job.payload)
    data["result"] = result_to_json(job.result)
    data["status"] = job.status.value
    return {name: "" if value is None else value for name, value in data.items()}


def _from_hash(data: dict[str, str]) -> Job:
    """The reverse of _to_hash. Pydantic turns the number strings back into numbers."""
    return Job(
        **{
            **data,
            "payload": json.loads(data["payload"]),
            "last_error": data["last_error"] or None,
            # .get because jobs saved before this field existed do not have it
            "result": json.loads(data.get("result") or "null"),
            "run_at": data["run_at"] or None,
        }
    )
