"""The functions that do the work, looked up by job type.

These four are demo handlers for testing the queue. Other projects add their own with register().
A handler gets the payload, returns a JSON-friendly result, and raises to report failure.
A normal exception means "try again later". PermanentError means "do not bother".

IMPORTANT: a handler can run twice for the same job. The queue promises "at least once": if
a worker dies after doing the work but before saving that it is done, the job runs again.
So a handler must be safe to repeat. For example, set a value instead of adding to it, or
check whether the email was already sent before sending it.
"""

import random
import time
from collections.abc import Callable
from typing import Any

Payload = dict[str, Any]


class PermanentError(Exception):
    """Raise this when retrying cannot help, for example when the input is wrong."""


def echo(payload: Payload) -> Payload:
    """Return the payload unchanged."""
    return payload


def sleep(payload: Payload) -> None:
    """Pretend to do slow work. Payload: {"seconds": 2}"""
    time.sleep(float(payload.get("seconds", 1)))


def fail(payload: Payload) -> None:
    """Always fail."""
    raise RuntimeError("this job always fails")


def flaky(payload: Payload) -> None:
    """Fail at random. Payload: {"fail_probability": 0.5}"""
    if random.random() < float(payload.get("fail_probability", 0.5)):
        raise RuntimeError("this job failed at random")


HANDLERS: dict[str, Callable[[Payload], Any]] = {
    "echo": echo,
    "sleep": sleep,
    "fail": fail,
    "flaky": flaky,
}


def register(job_type: str, handler: Callable[[Payload], Any]) -> None:
    """Add a job type. Call this before the worker starts."""
    # Replacing a handler silently would make jobs run the wrong code
    if job_type in HANDLERS:
        raise ValueError(f"job type {job_type!r} is already registered")
    HANDLERS[job_type] = handler
