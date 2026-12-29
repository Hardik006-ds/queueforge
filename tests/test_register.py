"""Adding a job type from outside queueforge with register()."""

import pytest

from queueforge import handlers, queue, worker
from queueforge.models import JobStatus


@pytest.fixture(autouse=True)
def restore_handlers(monkeypatch):
    """Give each test its own copy of the handlers, so none stay registered afterwards."""
    handlers_copy = dict(handlers.HANDLERS)
    # Both modules hold the name HANDLERS, so both must point at the copy
    monkeypatch.setattr(handlers, "HANDLERS", handlers_copy)
    monkeypatch.setattr(worker, "HANDLERS", handlers_copy)


def test_worker_runs_a_registered_job(client):
    handlers.register("hello", lambda payload: {"message": f"hello {payload['name']}"})

    job = queue.enqueue(client, "hello", payload={"name": "Asha"}, max_attempts=3)
    worker.process_job(client, queue.take_job(client, wait_seconds=1))

    finished = queue.get_job(client, job.id)
    assert finished.status == JobStatus.DONE
    assert finished.result == {"message": "hello Asha"}


def test_used_name_is_refused_and_the_first_handler_stays():
    def first(payload):
        return "first"

    def second(payload):
        return "second"

    handlers.register("hello", first)
    with pytest.raises(ValueError, match="'hello' is already registered"):
        handlers.register("hello", second)

    assert handlers.HANDLERS["hello"] is first


def test_built_in_name_is_refused():
    with pytest.raises(ValueError, match="'echo' is already registered"):
        handlers.register("echo", lambda payload: None)

    assert handlers.HANDLERS["echo"] is handlers.echo
