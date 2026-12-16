"""The tests clear their database, so the check protecting real jobs is tested too."""

import pytest
import redis
from conftest import refuse_database_zero


# Creating a client does not connect, so these tests never touch database 0
@pytest.mark.parametrize("url", ["redis://redis:6379/0", "redis://redis:6379"])
def test_database_zero_is_refused(url):
    with pytest.raises(pytest.exit.Exception, match="Refusing to run"):
        refuse_database_zero(redis.Redis.from_url(url))


def test_another_database_is_allowed():
    refuse_database_zero(redis.Redis.from_url("redis://redis:6379/15"))
