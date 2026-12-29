"""Jobs that fail for good, and sending them back for another try."""

import threading
import time

from queueforge import keys, queue, scheduler, worker
from queueforge.models import JobStatus
from queueforge.redis_client import create_redis_client


def take_and_start(client):
    """Do what a worker does before it runs a handler."""
    job_id = queue.take_job(client, wait_seconds=1)
    assert queue.start_job(client, job_id, "token", lease_seconds=30)


def make_dead_job(client):
    """Create a job and mark it dead, without running a handler."""
    job = queue.enqueue(client, "fail", payload={}, max_attempts=1)
    take_and_start(client)
    queue.mark_dead(client, job.id, "token", attempts=1, error="RuntimeError: test")
    return job.id


def test_job_that_runs_out_of_attempts_joins_the_dead_list(client):
    job = queue.enqueue(client, "fail", payload={}, max_attempts=1)
    worker.process_job(client, queue.take_job(client, wait_seconds=1))

    assert client.lrange(keys.DEAD, 0, -1) == [job.id]
    assert client.lrange(keys.PROCESSING, 0, -1) == []


def test_permanent_error_joins_the_dead_list(client):
    job = queue.enqueue(client, "no_such_type", payload={}, max_attempts=3)
    worker.process_job(client, queue.take_job(client, wait_seconds=1))

    assert client.lrange(keys.DEAD, 0, -1) == [job.id]


def test_dead_jobs_are_listed_newest_first_in_pages(client):
    ids = [make_dead_job(client) for _ in range(5)]
    newest_first = ids[::-1]

    first_page = queue.list_dead(client, limit=2, offset=0)
    last_page = queue.list_dead(client, limit=2, offset=4)
    past_the_end = queue.list_dead(client, limit=2, offset=10)

    assert [job.id for job in first_page.jobs] == newest_first[:2]
    assert [job.id for job in last_page.jobs] == newest_first[4:]
    assert past_the_end.jobs == []
    assert first_page.total == last_page.total == past_the_end.total == 5


def test_requeue_gives_the_job_a_fresh_start(client):
    # Send the job through a retry first, so run_at has a value that requeue must clear
    job = queue.enqueue(client, "fail", payload={"n": 1}, max_attempts=2)
    take_and_start(client)
    queue.schedule_retry(
        client, job.id, "token", 1, "RuntimeError: first", run_at=time.time() - 1
    )
    scheduler.move_due_jobs(client)
    take_and_start(client)
    queue.mark_dead(client, job.id, "token", attempts=2, error="RuntimeError: second")
    dead = queue.get_job(client, job.id)
    assert dead.run_at is not None

    assert queue.requeue_dead(client, job.id) is True

    requeued = queue.get_job(client, job.id)
    assert requeued.status == JobStatus.WAITING
    assert requeued.attempts == 0
    assert requeued.run_at is None
    assert requeued.updated_at > dead.updated_at
    # Kept on purpose, so you can still see why it died
    assert requeued.last_error == "RuntimeError: second"
    assert requeued.payload == {"n": 1}
    assert client.lrange(keys.DEAD, 0, -1) == []
    assert client.lrange(keys.WAITING, 0, -1) == [job.id]


def test_requeue_refuses_a_job_that_is_not_dead(client):
    job = queue.enqueue(client, "echo", payload={}, max_attempts=3)

    assert queue.requeue_dead(client, job.id) is False
    # Still queued once, not twice
    assert client.lrange(keys.WAITING, 0, -1) == [job.id]


def test_many_requeues_at_once_queue_the_job_only_once(client):
    thread_count = 10
    # One round can pass by luck even with broken code, so compete for many jobs
    job_ids = [make_dead_job(client) for _ in range(50)]
    wins = []
    # The barrier holds every thread until all are ready, so they really compete
    barrier = threading.Barrier(thread_count)

    def requeue_all():
        # Each thread gets its own connection, opened now so it cannot delay the race
        with create_redis_client() as own_client:
            own_client.ping()
            for job_id in job_ids:
                barrier.wait()
                if queue.requeue_dead(own_client, job_id):
                    wins.append(job_id)

    threads = [threading.Thread(target=requeue_all) for _ in range(thread_count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    # Every job was won exactly once, and queued exactly once
    assert sorted(wins) == sorted(job_ids)
    assert sorted(client.lrange(keys.WAITING, 0, -1)) == sorted(job_ids)
