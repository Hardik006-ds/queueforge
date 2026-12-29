"""The same idempotency key must never create two jobs."""

import threading

import pytest
from fastapi.testclient import TestClient

from queueforge import api, keys, queue
from queueforge.redis_client import create_redis_client


def enqueue_once(client, key, delay_seconds=None, window_seconds=60):
    return queue.enqueue_once(client, key, window_seconds, "echo", {"n": 1}, 3, delay_seconds)


def test_same_key_returns_the_first_job(client):
    http = TestClient(api.app)
    body = {"type": "echo", "payload": {"n": 1}, "idempotency_key": "order-42"}

    first = http.post("/jobs", json=body)
    second = http.post("/jobs", json=body)

    assert (first.status_code, second.status_code) == (201, 200)
    assert first.json() == second.json()
    assert client.lrange(keys.WAITING, 0, -1) == [first.json()["id"]]
    assert len(client.keys(keys.job_key("*"))) == 1


def test_different_keys_create_different_jobs(client):
    assert enqueue_once(client, "a")[0].id != enqueue_once(client, "b")[0].id
    assert client.llen(keys.WAITING) == 2


def test_saved_job_matches_the_returned_job(client):
    job, created = enqueue_once(client, "a")
    assert created
    assert queue.get_job(client, job.id) == job


def test_key_works_with_a_delay(client):
    job, _ = enqueue_once(client, "a", delay_seconds=10)
    assert client.zscore(keys.DELAYED, job.id) == pytest.approx(job.run_at)
    assert client.llen(keys.WAITING) == 0


def test_key_is_forgotten_after_the_window(client):
    first, _ = enqueue_once(client, "a", window_seconds=60)
    redis_key = keys.idempotency_key("a")
    assert 0 < client.ttl(redis_key) <= 60

    # Expire it now instead of waiting a minute
    client.expire(redis_key, 0)
    second, created = enqueue_once(client, "a")
    assert created
    assert second.id != first.id


def test_same_key_at_the_same_time_creates_one_job(client):
    thread_count = 10
    keys_to_use = [f"key-{n}" for n in range(50)]
    created_keys = []
    barrier = threading.Barrier(thread_count)

    def send_all():
        with create_redis_client() as own_client:
            own_client.ping()
            for key in keys_to_use:
                barrier.wait()
                if enqueue_once(own_client, key)[1]:
                    created_keys.append(key)

    threads = [threading.Thread(target=send_all) for _ in range(thread_count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(created_keys) == sorted(keys_to_use)
    assert client.llen(keys.WAITING) == len(keys_to_use)
