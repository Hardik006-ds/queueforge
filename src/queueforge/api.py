"""The HTTP API."""

import logging
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

from queueforge import queue
from queueforge.config import settings
from queueforge.handlers import HANDLERS
from queueforge.models import DeadJobs, Job, JobCreate, Stats
from queueforge.redis_client import create_redis_client

logger = logging.getLogger("uvicorn.error")

app = FastAPI(title="queueforge")
redis_client = create_redis_client()


@app.exception_handler(RedisError)
def handle_redis_error(request: Request, error: RedisError) -> JSONResponse:
    """Turn a Redis failure in any endpoint into a clear 503."""
    # Full details go to our logs. Callers get a short message with no internals.
    logger.warning("Redis error on %s %s: %s", request.method, request.url.path, error)
    return JSONResponse(
        status_code=503,
        content={"status": "error", "redis": False, "error": "Cannot reach Redis"},
    )


@app.exception_handler(RequestValidationError)
def handle_bad_input(request: Request, error: RequestValidationError) -> JSONResponse:
    """Say what was wrong with the request, without repeating the bad input back."""
    # The default reply includes the input, and crashes if that input is not valid JSON
    problems = [{"loc": item["loc"], "msg": item["msg"]} for item in error.errors()]
    return JSONResponse(status_code=422, content={"detail": problems})


@app.get("/health")
def health():
    """Report whether the API can reach Redis."""
    # If this raises, handle_redis_error above sends the 503
    redis_client.ping()
    return {"status": "ok", "redis": True}


@app.post("/jobs", status_code=201)
def create_job(body: JobCreate, response: Response) -> Job:
    """Create a job and queue it. A repeated idempotency_key returns the first job."""
    # Tell the caller now, instead of accepting a job that can only fail later
    if body.type not in HANDLERS:
        known_types = ", ".join(sorted(HANDLERS))
        raise HTTPException(
            status_code=400,
            detail=f"Unknown job type {body.type!r}. Known types: {known_types}",
        )
    max_attempts = body.max_attempts or settings.default_max_attempts
    if body.idempotency_key is None:
        return queue.enqueue(
            redis_client, body.type, body.payload, max_attempts, body.delay_seconds
        )

    job, created = queue.enqueue_once(
        redis_client,
        body.idempotency_key,
        settings.idempotency_window_seconds,
        body.type,
        body.payload,
        max_attempts,
        body.delay_seconds,
    )
    if not created:
        # 201 means "created", and this time nothing was
        response.status_code = 200
    return job


@app.get("/jobs/{job_id}")
def read_job(job_id: str) -> Job:
    """Return one job."""
    job = queue.get_job(redis_client, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.get("/stats")
def read_stats() -> Stats:
    """Count the jobs in each state."""
    return queue.get_stats(redis_client)


@app.get("/dead")
def read_dead_jobs(
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    # The upper limit only keeps absurd numbers from causing an error inside Redis
    offset: Annotated[int, Query(ge=0, le=1_000_000_000)] = 0,
) -> DeadJobs:
    """List jobs that failed for good, newest first. Use offset to see later pages."""
    return queue.list_dead(redis_client, limit, offset)


@app.post("/dead/{job_id}/requeue")
def requeue_dead_job(job_id: str) -> Job:
    """Send a dead job back to the waiting list with its attempts reset."""
    if queue.get_job(redis_client, job_id) is None:
        raise HTTPException(status_code=404, detail="Job not found")
    if not queue.requeue_dead(redis_client, job_id):
        raise HTTPException(status_code=409, detail="Job is not in the dead letter list")
    # A free worker can start the job at once, so the status may already be past "waiting"
    return queue.get_job(redis_client, job_id)
