"""The one place that creates a Redis connection."""

import redis

from queueforge.config import settings

# How long to wait for a Redis reply. This must be longer than the worker's
# BLMOVE wait (BLOCK_SECONDS in worker.py), or waiting for a job would time out.
SOCKET_TIMEOUT_SECONDS = 5


def create_redis_client() -> redis.Redis:
    """Create a client. It connects on the first command, not here."""
    return redis.Redis.from_url(
        settings.redis_url,
        # Redis sends bytes by default. This gives us normal Python strings.
        decode_responses=True,
        # Without timeouts, a frozen Redis would make our requests hang forever
        socket_connect_timeout=2,
        socket_timeout=SOCKET_TIMEOUT_SECONDS,
    )
