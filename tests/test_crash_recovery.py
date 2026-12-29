"""Leases, the heartbeat and the reaper."""

import dataclasses
import threading
import time

from queueforge import keys, queue, reaper, worker
from queueforge.handlers import HANDLERS
from queueforge.models import JobStatus
from queueforge.redis_client import create_redis_client

LEASE = 30


def start_a_job(client, token="worker-a", max_attempts=3):
    """Queue a job, take it and start it, like a worker that then dies."""
    job = queue.enqueue(client, "echo", payload={"n": 1}, max_attempts=max_attempts)
    assert queue.take_job(client, wait_seconds=1) == job.id
    assert queue.start_job(client, job.id, token, LEASE)
    return job.id


def reap_after_lease(client):
    """Run the reaper as if the lease time had already passed."""
    return reaper.reap_expired_jobs(client, LEASE, now=time.time() + LEASE + 1)


def test_healthy_job_is_left_alone(client):
    job_id = start_a_job(client)

    assert reaper.reap_expired_jobs(client, LEASE) == []
    assert client.lrange(keys.PROCESSING, 0, -1) == [job_id]


def test_job_of_a_dead_worker_is_recovered_and_finished(client):
    job_id = start_a_job(client)

    assert reap_after_lease(client) == [job_id]
    job = queue.get_job(client, job_id)
    assert job.status == JobStatus.WAITING
    assert job.attempts == 1
    assert "Lease expired" in job.last_error
    assert client.llen(keys.PROCESSING) == 0
    assert client.zcard(keys.LEASES) == 0

    # Another worker can now finish it
    worker.process_job(client, queue.take_job(client, wait_seconds=1))
    assert queue.get_job(client, job_id).status == JobStatus.DONE


def test_job_without_a_lease_is_recovered_too(client):
    # The worker died right after taking the job, before it could get a lease
    job = queue.enqueue(client, "echo", payload={}, max_attempts=3)
    queue.take_job(client, wait_seconds=1)

    # First the reaper only gives it a deadline, in case the worker is just about to start
    assert reaper.reap_expired_jobs(client, LEASE) == []
    assert client.zscore(keys.LEASES, job.id) is not None
    assert reap_after_lease(client) == [job.id]
    assert queue.get_job(client, job.id).status == JobStatus.WAITING


def test_job_that_keeps_killing_workers_ends_up_dead(client):
    job_id = start_a_job(client, max_attempts=1)

    reap_after_lease(client)

    assert queue.get_job(client, job_id).status == JobStatus.DEAD
    assert client.lrange(keys.DEAD, 0, -1) == [job_id]
    assert client.llen(keys.WAITING) == 0


def test_slow_worker_cannot_overwrite_the_new_owner(client):
    job_id = start_a_job(client, token="slow")
    reap_after_lease(client)
    assert queue.take_job(client, wait_seconds=1) == job_id
    assert queue.start_job(client, job_id, "new", LEASE)

    # The slow worker wakes up. Everything it tries must be refused.
    assert not queue.renew_lease(client, job_id, "slow", LEASE)
    assert not queue.mark_done(client, job_id, "slow", '"old result"')
    assert not queue.mark_dead(client, job_id, "slow", 3, "old error")
    assert not queue.schedule_retry(client, job_id, "slow", 1, "old error", time.time())
    assert client.lrange(keys.PROCESSING, 0, -1) == [job_id]
    assert client.llen(keys.DEAD) == client.zcard(keys.DELAYED) == 0

    assert queue.mark_done(client, job_id, "new", '"new result"')
    assert queue.get_job(client, job_id).result == "new result"


def test_worker_cannot_start_a_job_that_was_given_away(client):
    job = queue.enqueue(client, "echo", payload={}, max_attempts=3)
    queue.take_job(client, wait_seconds=1)
    reaper.reap_expired_jobs(client, LEASE)
    reap_after_lease(client)

    assert not queue.start_job(client, job.id, "too-late", LEASE)
    assert queue.get_job(client, job.id).status == JobStatus.WAITING


def test_heartbeat_keeps_a_long_job_alive(client, monkeypatch):
    short_lease = dataclasses.replace(worker.settings, lease_seconds=1)
    monkeypatch.setattr(worker, "settings", short_lease)
    reaped = []

    def long_job(payload):
        # Runs longer than the 1 second lease, while a reaper keeps looking
        end = time.time() + 1.6
        while time.time() < end:
            reaped.extend(reaper.reap_expired_jobs(client, 1))
            time.sleep(0.05)

    monkeypatch.setitem(HANDLERS, "long", long_job)
    job = queue.enqueue(client, "long", payload={}, max_attempts=3)
    worker.process_job(client, queue.take_job(client, wait_seconds=1))

    assert reaped == []
    assert queue.get_job(client, job.id).status == JobStatus.DONE
    assert client.zcard(keys.LEASES) == 0


def test_competing_reapers_recover_each_job_once(client):
    thread_count = 8
    job_ids = sorted(start_a_job(client) for _ in range(100))
    reaped = []
    barrier = threading.Barrier(thread_count)

    def run_reaper():
        with create_redis_client() as own_client:
            own_client.ping()
            barrier.wait()
            reaped.extend(reap_after_lease(own_client))

    threads = [threading.Thread(target=run_reaper) for _ in range(thread_count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(reaped) == job_ids
    assert sorted(client.lrange(keys.WAITING, 0, -1)) == job_ids
    assert all(queue.get_job(client, job_id).attempts == 1 for job_id in job_ids)
