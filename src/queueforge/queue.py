"""Everything that reads or changes jobs in Redis."""

import json
import time
import uuid
from typing import Any

import redis

from queueforge import keys, scripts
from queueforge.models import DeadJobs, Job, JobStatus, Stats


def enqueue(
    client: redis.Redis,
    job_type: str,
    payload: dict[str, Any],
    max_attempts: int,
    delay_seconds: float | None = None,
) -> Job:
    """Save a new job and queue it, now or after delay_seconds."""
    job = _new_job(job_type, payload, max_attempts, delay_seconds)

    # transaction=True wraps both commands in MULTI/EXEC, so no other program
    # can see a job that is saved but not queued, or queued but not saved.
    with client.pipeline(transaction=True) as pipe:
        pipe.hset(keys.job_key(job.id), mapping=_to_hash(job))
        if job.run_at:
            # A sorted set ordered by time makes "which jobs are due?" a quick lookup
            pipe.zadd(keys.DELAYED, {job.id: job.run_at})
        else:
            # Push on the left. Workers take from the right, so the oldest job runs first.
            pipe.lpush(keys.WAITING, job.id)
        pipe.execute()
    return job


def enqueue_once(
    client: redis.Redis,
    idempotency_key: str,
    window_seconds: int,
    job_type: str,
    payload: dict[str, Any],
    max_attempts: int,
    delay_seconds: float | None = None,
) -> tuple[Job, bool]:
    """Like enqueue, but the same key within the window returns the first job again.

    Returns the job, and whether this call created it.
    """
    job = _new_job(job_type, payload, max_attempts, delay_seconds)
    script_keys = [
        keys.idempotency_key(idempotency_key),
        keys.job_key(job.id),
        keys.WAITING,
        keys.DELAYED,
    ]
    fields = [item for pair in _to_hash(job).items() for item in pair]
    winner_id = _run_script(
        client,
        scripts.ENQUEUE_ONCE,
        script_keys,
        job.id,
        window_seconds,
        job.run_at or "",
        *fields,
    )
    if winner_id == job.id:
        return job, True
    return get_job(client, winner_id), False


def _new_job(
    job_type: str,
    payload: dict[str, Any],
    max_attempts: int,
    delay_seconds: float | None,
) -> Job:
    """Build a job without saving it."""
    now = time.time()
    # A delay of 0 is the same as no delay
    run_at = now + delay_seconds if delay_seconds else None
    return Job(
        id=str(uuid.uuid4()),
        type=job_type,
        payload=payload,
        status=JobStatus.DELAYED if run_at else JobStatus.WAITING,
        attempts=0,
        max_attempts=max_attempts,
        last_error=None,
        created_at=now,
        updated_at=now,
        run_at=run_at,
    )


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


def start_job(
    client: redis.Redis, job_id: str, token: str, lease_seconds: float
) -> bool:
    """Mark a taken job as processing and lease it to this worker.

    Returns False if the job was given to someone else in the meantime.
    """
    now = time.time()
    script_keys = [keys.PROCESSING, keys.LEASES, keys.job_key(job_id)]
    return _run_script(
        client, scripts.START_JOB, script_keys, job_id, token, now + lease_seconds, now
    ) == 1


def renew_lease(
    client: redis.Redis, job_id: str, token: str, lease_seconds: float
) -> bool:
    """Move the deadline forward. Returns False if the lease is no longer ours."""
    script_keys = [keys.LEASES, keys.job_key(job_id)]
    deadline = time.time() + lease_seconds
    return _run_script(client, scripts.RENEW_LEASE, script_keys, job_id, token, deadline) == 1


def mark_done(client: redis.Redis, job_id: str, token: str, result_json: str) -> bool:
    """Record success and save the result. Returns False if the lease was lost."""
    return _finish_job(client, job_id, token, JobStatus.DONE, {"result": result_json})


def mark_dead(
    client: redis.Redis, job_id: str, token: str, attempts: int, error: str
) -> bool:
    """Record that the job failed for good, and add it to the dead letter list.

    Returns False if the lease was lost.
    """
    changes = {"attempts": attempts, "last_error": error}
    return _finish_job(client, job_id, token, JobStatus.DEAD, changes)


def schedule_retry(
    client: redis.Redis, job_id: str, token: str, attempts: int, error: str, run_at: float
) -> bool:
    """Record a failure and park the job until run_at. Returns False if the lease was lost."""
    changes = {"attempts": attempts, "last_error": error, "run_at": run_at}
    return _finish_job(client, job_id, token, JobStatus.RETRYING, changes)


def _finish_job(
    client: redis.Redis,
    job_id: str,
    token: str,
    status: JobStatus,
    changes: dict[str, str | int | float],
) -> bool:
    """Save the outcome and take the job off the processing list, if the lease is ours."""
    destination = {
        JobStatus.DONE: keys.DONE_COUNT,
        JobStatus.RETRYING: keys.DELAYED,
        JobStatus.DEAD: keys.DEAD,
    }[status]
    script_keys = [keys.PROCESSING, keys.LEASES, keys.job_key(job_id), destination]
    # The script wants a flat list: name, value, name, value...
    fields = [item for pair in changes.items() for item in pair]
    fields += ["updated_at", time.time()]
    return _run_script(
        client,
        scripts.FINISH_JOB,
        script_keys,
        job_id,
        token,
        status.value,
        changes.get("run_at", ""),
        *fields,
    ) == 1


def add_missing_leases(client: redis.Redis, deadline: float) -> None:
    """Give every job in processing that has no lease a deadline.

    A live worker replaces it with its own lease a moment later. If the worker died before
    it could, the deadline passes and the job is recovered like any other.
    """
    job_ids = client.lrange(keys.PROCESSING, 0, -1)
    if job_ids:
        # nx=True adds missing leases only, and never changes one that exists
        client.zadd(keys.LEASES, {job_id: deadline for job_id in job_ids}, nx=True)


def find_expired_leases(client: redis.Redis, now: float) -> list[str]:
    """Ids of jobs whose worker missed its deadline, at most 100 at a time."""
    return client.zrangebyscore(keys.LEASES, "-inf", now, start=0, num=100)


def reap_job(client: redis.Redis, job_id: str, now: float) -> str | None:
    """Take an expired job away from its worker. Returns its new status, or None if skipped."""
    script_keys = [
        keys.PROCESSING,
        keys.LEASES,
        keys.job_key(job_id),
        keys.WAITING,
        keys.DEAD,
    ]
    error = "Lease expired: the worker stopped responding"
    status = _run_script(client, scripts.REAP_JOB, script_keys, job_id, now, error)
    return None if status == "skipped" else status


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
    return _run_script(client, scripts.REQUEUE_DEAD, script_keys, job_id, time.time()) == 1


def get_stats(client: redis.Redis) -> Stats:
    """Count the jobs in each state."""
    # One transaction, so all the numbers are from the same moment
    with client.pipeline(transaction=True) as pipe:
        pipe.llen(keys.WAITING)
        pipe.zcard(keys.DELAYED)
        pipe.llen(keys.PROCESSING)
        pipe.get(keys.DONE_COUNT)
        pipe.llen(keys.DEAD)
        # Only leases whose deadline is still in the future
        pipe.zcount(keys.LEASES, time.time(), "+inf")
        waiting, delayed, processing, done, dead, active_leases = pipe.execute()
    return Stats(
        waiting=waiting,
        delayed=delayed,
        processing=processing,
        done=done or 0,
        dead=dead,
        active_leases=active_leases,
    )


def find_due_jobs(client: redis.Redis, now: float) -> list[str]:
    """Ids of delayed jobs whose time has come, earliest first, at most 100 at a time."""
    return client.zrangebyscore(keys.DELAYED, "-inf", now, start=0, num=100)


def move_due_job(client: redis.Redis, job_id: str, now: float) -> bool:
    """Queue one due job. Returns False if another scheduler got to it first."""
    script_keys = [keys.DELAYED, keys.job_key(job_id), keys.WAITING]
    return _run_script(client, scripts.MOVE_DUE_JOB, script_keys, job_id, now) == 1


def drop_missing_job(client: redis.Redis, job_id: str) -> None:
    """Remove an id whose job data no longer exists."""
    with client.pipeline(transaction=True) as pipe:
        pipe.lrem(keys.PROCESSING, 1, job_id)
        pipe.zrem(keys.LEASES, job_id)
        pipe.execute()


def _run_script(
    client: redis.Redis, script: str, script_keys: list[str], *args: str | int | float
) -> int | str:
    """Run a Lua script. Redis needs to be told how many of the values are keys."""
    return client.eval(script, len(script_keys), *script_keys, *args)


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
