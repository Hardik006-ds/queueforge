"""Shared test setup. pytest loads this file automatically."""

import pytest
import redis

from queueforge.redis_client import create_redis_client


def refuse_database_zero(client: redis.Redis) -> None:
    """Stop the whole test run if this client points at database 0, where real jobs live."""
    # Ask the client itself, not the URL text. A URL with no number also means database 0.
    database = client.connection_pool.connection_kwargs.get("db", 0)
    if database == 0:
        pytest.exit(
            "Refusing to run: tests clear their Redis database, and database 0 holds real "
            "jobs. Use: docker compose run --build --rm tests",
            returncode=1,
        )


@pytest.fixture
def client():
    """A Redis client on an empty test database."""
    client = create_redis_client()
    refuse_database_zero(client)

    # flushdb clears only this client's database. Never use flushall, which clears them all.
    client.flushdb()
    yield client
    client.flushdb()
    client.close()
