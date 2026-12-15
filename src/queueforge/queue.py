"""Saving jobs to Redis and loading them back."""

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


def _to_hash(job: Job) -> dict[str, str | int | float]:
    """Redis hashes hold only flat text, so payload becomes JSON and None becomes ""."""
    data = job.model_dump()
    data["payload"] = json.dumps(job.payload)
    data["status"] = job.status.value
    return {name: "" if value is None else value for name, value in data.items()}


def _from_hash(data: dict[str, str]) -> Job:
    """The reverse of _to_hash. Pydantic turns the number strings back into numbers."""
    return Job(
        **{
            **data,
            "payload": json.loads(data["payload"]),
            "last_error": data["last_error"] or None,
            "run_at": data["run_at"] or None,
        }
    )
