"""The worker: take a job, run it, record the outcome, repeat.

Run with: python -m queueforge.worker
"""

import logging
import signal
import socket
import threading

import redis
from redis.exceptions import RedisError

from queueforge import queue
from queueforge.handlers import HANDLERS
from queueforge.redis_client import SOCKET_TIMEOUT_SECONDS, create_redis_client

# How long to wait inside Redis for a job before checking if we were asked to stop
BLOCK_SECONDS = 2

HOSTNAME = socket.gethostname()

logger = logging.getLogger("queueforge.worker")


def setup_logging() -> None:
    """Put the worker's hostname and the job id in every log line."""
    handler = logging.StreamHandler()
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s %(levelname)s worker=%(worker)s job=%(job_id)s %(message)s",
            # Used when a line is not about one particular job
            defaults={"worker": HOSTNAME, "job_id": "-"},
        )
    )
    logging.basicConfig(level=logging.INFO, handlers=[handler])


def process_job(client: redis.Redis, job_id: str) -> None:
    """Run one job and record whether it worked."""
    about_job = {"job_id": job_id}

    job = queue.get_job(client, job_id)
    if job is None:
        queue.drop_missing_job(client, job_id)
        logger.error("job data not found, removed the id", extra=about_job)
        return

    queue.mark_processing(client, job_id)
    logger.info("started type=%s", job.type, extra=about_job)

    try:
        handler = HANDLERS.get(job.type)
        if handler is None:
            raise ValueError(f"no handler for job type {job.type!r}")
        # Converting to JSON is inside the try because a bad result is also a job failure
        result_json = queue.result_to_json(handler(job.payload))
    except Exception as error:
        # TEMPORARY: step 4 will retry here instead of giving up on the first failure
        queue.mark_dead(client, job_id, f"{type(error).__name__}: {error}")
        # %r keeps the error on one line, so every line has the worker and job id
        logger.error("failed error=%r", error, extra=about_job)
        return

    queue.mark_done(client, job_id, result_json)
    logger.info("done result=%s", result_json, extra=about_job)


def run(client: redis.Redis, stop: threading.Event) -> None:
    """Process jobs one at a time until asked to stop."""
    while not stop.is_set():
        job_id = None
        try:
            job_id = queue.take_job(client, BLOCK_SECONDS)
            if job_id is not None:
                process_job(client, job_id)
        except RedisError as error:
            # Keep the worker alive, and pause so we do not flood a struggling Redis
            logger.error("redis error: %s", error, extra={"job_id": job_id or "-"})
            stop.wait(1)


def main() -> None:
    setup_logging()
    # If the socket gave up first, every quiet period would look like a Redis failure
    if BLOCK_SECONDS >= SOCKET_TIMEOUT_SECONDS:
        raise RuntimeError("BLOCK_SECONDS must be shorter than SOCKET_TIMEOUT_SECONDS")

    stop = threading.Event()

    def request_stop(signal_number: int, frame: object) -> None:
        # Only set a flag. The loop sees it after the current job finishes.
        logger.info("%s received, stopping", signal.Signals(signal_number).name)
        stop.set()

    signal.signal(signal.SIGINT, request_stop)  # Ctrl+C
    signal.signal(signal.SIGTERM, request_stop)  # docker compose stop

    logger.info("worker ready")
    run(create_redis_client(), stop)
    logger.info("worker stopped")


if __name__ == "__main__":
    main()
