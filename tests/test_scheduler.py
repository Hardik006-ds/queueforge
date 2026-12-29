"""Delayed jobs, retries that become due, and schedulers that compete."""

import threading
import time

from queueforge import keys, queue, scheduler
from queueforge.models import JobStatus
from queueforge.redis_client import create_redis_client


def test_delayed_job_waits_until_it_is_due(client):
    job = queue.enqueue(client, "echo", payload={}, max_attempts=3, delay_seconds=10)
    assert job.status == JobStatus.DELAYED
    assert client.zscore(keys.DELAYED, job.id) == job.run_at
    assert client.llen(keys.WAITING) == 0

    # Pretend to be just before, then just after, the due time. No sleeping needed.
    assert scheduler.move_due_jobs(client, now=job.run_at - 0.1) == []
    assert client.llen(keys.WAITING) == 0
    assert scheduler.move_due_jobs(client, now=job.run_at + 0.1) == [job.id]

    assert queue.get_job(client, job.id).status == JobStatus.WAITING
    assert client.lrange(keys.WAITING, 0, -1) == [job.id]
    assert client.zcard(keys.DELAYED) == 0


def test_no_delay_means_queued_at_once(client):
    for delay in (None, 0):
        job = queue.enqueue(client, "echo", payload={}, max_attempts=3, delay_seconds=delay)
        assert job.status == JobStatus.WAITING
        assert job.run_at is None
    assert client.llen(keys.WAITING) == 2
    assert client.zcard(keys.DELAYED) == 0


def test_earliest_due_job_is_queued_first(client):
    later = queue.enqueue(client, "echo", payload={}, max_attempts=3, delay_seconds=20)
    sooner = queue.enqueue(client, "echo", payload={}, max_attempts=3, delay_seconds=10)

    scheduler.move_due_jobs(client, now=time.time() + 30)

    assert queue.take_job(client, wait_seconds=1) == sooner.id
    assert queue.take_job(client, wait_seconds=1) == later.id


def test_competing_schedulers_move_each_job_once(client):
    thread_count = 8
    jobs = [
        queue.enqueue(client, "echo", payload={}, max_attempts=3, delay_seconds=10)
        for _ in range(100)
    ]
    moved = []
    barrier = threading.Barrier(thread_count)

    def run_scheduler():
        # Each thread gets its own connection, opened now so it cannot delay the race
        with create_redis_client() as own_client:
            own_client.ping()
            barrier.wait()
            moved.extend(scheduler.move_due_jobs(own_client, now=time.time() + 30))

    threads = [threading.Thread(target=run_scheduler) for _ in range(thread_count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    expected = sorted(job.id for job in jobs)
    assert sorted(moved) == expected
    assert sorted(client.lrange(keys.WAITING, 0, -1)) == expected
