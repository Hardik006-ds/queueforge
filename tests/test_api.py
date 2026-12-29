"""The HTTP API, called the way a real client would."""

import pytest
import redis
from fastapi.testclient import TestClient

from queueforge import api, keys, queue, worker


@pytest.fixture
def http(client):
    # Asking for "client" first runs its safety check: the API uses the same database
    return TestClient(api.app)


def test_create_and_read_a_job(http, client):
    created = http.post("/jobs", json={"type": "echo", "payload": {"msg": "hi"}})
    assert created.status_code == 201
    job = created.json()
    assert (job["status"], job["attempts"], job["max_attempts"]) == ("waiting", 0, 3)

    assert http.get(f"/jobs/{job['id']}").json() == job
    assert client.lrange(keys.WAITING, 0, -1) == [job["id"]]


def test_job_runs_and_shows_its_result(http, client):
    job_id = http.post("/jobs", json={"type": "echo", "payload": {"msg": "hi"}}).json()["id"]
    worker.process_job(client, queue.take_job(client, wait_seconds=1))

    job = http.get(f"/jobs/{job_id}").json()
    assert job["status"] == "done"
    assert job["result"] == {"msg": "hi"}
    assert client.llen(keys.PROCESSING) == 0


@pytest.mark.parametrize(
    ("body", "status"),
    [
        ({"type": "no_such_type"}, 400),
        ({}, 422),
        ({"type": "echo", "max_attempts": 0}, 422),
        ({"type": "echo", "max_attempts": 21}, 422),
        ({"type": "echo", "delay_seconds": -1}, 422),
        ({"type": "echo", "delay_seconds": 1e12}, 422),
        ({"type": "echo", "idempotency_key": ""}, 422),
        ({"type": "echo", "max_attempt": 2}, 422),
    ],
)
def test_bad_requests_are_rejected_and_nothing_is_saved(http, client, body, status):
    assert http.post("/jobs", json=body).status_code == status
    assert client.dbsize() == 0


@pytest.mark.parametrize("payload", ['{"a": NaN}', '{"a": "\\ud800"}'])
def test_payload_that_is_not_valid_json_is_rejected(http, client, payload):
    body = f'{{"type": "echo", "payload": {payload}}}'
    response = http.post("/jobs", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 422
    assert client.dbsize() == 0


def test_missing_job_is_404(http):
    assert http.get("/jobs/nope").status_code == 404
    assert http.post("/dead/nope/requeue").status_code == 404


def test_dead_job_can_be_listed_and_requeued(http, client):
    job_id = http.post("/jobs", json={"type": "fail", "max_attempts": 1}).json()["id"]
    assert http.post(f"/dead/{job_id}/requeue").status_code == 409
    worker.process_job(client, queue.take_job(client, wait_seconds=1))

    dead = http.get("/dead").json()
    assert (dead["total"], dead["jobs"][0]["id"]) == (1, job_id)
    assert http.get("/dead?offset=1").json() == {"total": 1, "jobs": []}
    assert http.post(f"/dead/{job_id}/requeue").json()["status"] == "waiting"


def test_stats_count_every_state(http, client):
    http.post("/jobs", json={"type": "echo"})
    worker.process_job(client, queue.take_job(client, wait_seconds=1))
    http.post("/jobs", json={"type": "fail", "max_attempts": 1})
    worker.process_job(client, queue.take_job(client, wait_seconds=1))
    http.post("/jobs", json={"type": "echo"})
    queue.start_job(client, queue.take_job(client, wait_seconds=1), "token", 30)
    http.post("/jobs", json={"type": "echo", "delay_seconds": 60})
    http.post("/jobs", json={"type": "echo"})

    assert http.get("/stats").json() == {
        "waiting": 1,
        "delayed": 1,
        "processing": 1,
        "done": 1,
        "dead": 1,
        "active_leases": 1,
    }


def test_redis_failure_is_a_503(monkeypatch):
    # Nothing listens on port 1, so every command fails to connect
    broken = redis.Redis.from_url("redis://localhost:1")
    monkeypatch.setattr(api, "redis_client", broken)
    http = TestClient(api.app)

    for response in (http.get("/health"), http.get("/stats"), http.get("/jobs/x")):
        assert response.status_code == 503
        assert response.json()["error"] == "Cannot reach Redis"
