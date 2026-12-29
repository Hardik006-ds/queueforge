"""What the worker does when a job fails.

These skip the API and call the worker directly, because the API rejects unknown types.
"""

from queueforge import keys, queue, worker
from queueforge.handlers import HANDLERS, PermanentError
from queueforge.models import JobStatus


def run_one_job(client, job_type):
    """Queue a job with 3 attempts, let the worker process it once, and return it."""
    job = queue.enqueue(client, job_type, payload={}, max_attempts=3)
    worker.process_job(client, queue.take_job(client, wait_seconds=1))
    return queue.get_job(client, job.id)


def test_unknown_type_is_dead_without_a_retry(client):
    job = run_one_job(client, "no_such_type")

    assert job.status == JobStatus.DEAD
    assert job.attempts == 1
    assert "no handler for job type 'no_such_type'" in job.last_error
    assert client.zscore(keys.DELAYED, job.id) is None
    assert client.lrange(keys.PROCESSING, 0, -1) == []


def test_permanent_error_from_a_handler_is_dead_without_a_retry(client, monkeypatch):
    def handler(payload):
        raise PermanentError("the input is wrong")

    # monkeypatch removes this handler again when the test ends
    monkeypatch.setitem(HANDLERS, "permanent", handler)
    job = run_one_job(client, "permanent")

    assert job.status == JobStatus.DEAD
    assert job.attempts == 1
    assert job.last_error == "PermanentError: the input is wrong"
    assert client.zscore(keys.DELAYED, job.id) is None
    assert client.lrange(keys.PROCESSING, 0, -1) == []


def test_normal_error_is_retried(client):
    # Shows the two tests above pass because of PermanentError, not because every error is fatal
    job = run_one_job(client, "fail")

    assert job.status == JobStatus.RETRYING
    assert job.attempts == 1
    assert client.zscore(keys.DELAYED, job.id) == job.run_at
    # 2 seconds plus up to 25% jitter. updated_at is a moment after the wait was calculated.
    assert 1.9 < job.run_at - job.updated_at < 2.5
    assert client.lrange(keys.PROCESSING, 0, -1) == []
