"""The HTTP API."""

import logging

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

from queueforge.redis_client import create_redis_client

logger = logging.getLogger("uvicorn.error")

app = FastAPI(title="queueforge")
redis_client = create_redis_client()


@app.get("/health")
def health():
    """Report whether the API can reach Redis."""
    try:
        redis_client.ping()
    except RedisError as error:
        # Full details go to our logs. Callers get a short message with no internals.
        logger.warning("Health check failed: %s", error)
        return JSONResponse(
            status_code=503,
            content={"status": "error", "redis": False, "error": "Cannot reach Redis"},
        )
    return {"status": "ok", "redis": True}
