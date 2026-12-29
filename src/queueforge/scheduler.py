"""The scheduler: queue delayed jobs and retries when their time comes.

Every worker runs one in a background thread. That is safe because the script behind
queue.move_due_job lets only one of them move each job.
"""

import logging
import time

import redis

from queueforge import queue

logger = logging.getLogger("queueforge.worker")


def move_due_jobs(client: redis.Redis, now: float | None = None) -> list[str]:
    """Move every due job to the waiting list. Returns the ids this call moved."""
    # Tests pass their own "now", so they do not have to sleep
    now = time.time() if now is None else now
    moved = []
    for job_id in queue.find_due_jobs(client, now):
        if queue.move_due_job(client, job_id, now):
            logger.info("due, moved to waiting", extra={"job_id": job_id})
            moved.append(job_id)
    return moved
