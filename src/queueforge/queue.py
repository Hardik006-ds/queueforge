"""Everything that reads or changes jobs in Redis."""

import json
import time
import uuid
from typing import Any

import redis

from queueforge import keys
from queueforge.models import Job, JobStatus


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
    _finish(client, job_id, {"status": JobStatus.DONE.value, "result": result_json})


def mark_dead(client: redis.Redis, job_id: str, attempts: int, error: str) -> None:
    """Record that the job failed for good."""
    _finish(
        client,
        job_id,
        {"status": JobStatus.DEAD.value, "attempts": attempts, "last_error": error},
    )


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


def _finish(client: redis.Redis, job_id: str, changes: dict[str, str | int]) -> None:
    """Update the job and take it off the processing list in one transaction."""
    # Done together, so a finished job is never left in the processing list
    with client.pipeline(transaction=True) as pipe:
        pipe.hset(keys.job_key(job_id), mapping={**changes, "updated_at": time.time()})
        pipe.lrem(keys.PROCESSING, 1, job_id)
        pipe.execute()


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
