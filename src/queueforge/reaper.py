"""The reaper: recover jobs whose worker died.

A worker holds a lease on its job and keeps renewing it. When the worker dies, nobody
renews, the deadline passes, and the reaper puts the job back. Every worker runs a reaper
in a background thread, and the script behind queue.reap_job makes that safe.
"""

import logging
import time

import redis

from queueforge import queue

logger = logging.getLogger("queueforge.worker")


def reap_expired_jobs(
    client: redis.Redis, lease_seconds: float, now: float | None = None
) -> list[str]:
    """Recover every job with an expired lease. Returns the ids this call recovered."""
    # Tests pass their own "now", so they do not have to sleep
    now = time.time() if now is None else now
    # A worker can die after taking a job but before getting its lease
    queue.add_missing_leases(client, now + lease_seconds)

    reaped = []
    for job_id in queue.find_expired_leases(client, now):
        new_status = queue.reap_job(client, job_id, now)
        if new_status is not None:
            logger.warning(
                "lease expired, worker presumed dead, job is now %s",
                new_status,
                extra={"job_id": job_id},
            )
            reaped.append(job_id)
    return reaped
