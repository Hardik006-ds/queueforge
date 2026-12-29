"""Every Redis key name in one place, so a typo cannot create a second queue."""

PREFIX = "qf:"

WAITING = PREFIX + "waiting"
PROCESSING = PREFIX + "processing"
DELAYED = PREFIX + "delayed"
DEAD = PREFIX + "dead"
LEASES = PREFIX + "leases"
DONE_COUNT = PREFIX + "stats:done"


def job_key(job_id: str) -> str:
    """Key of the hash that holds one job."""
    return f"{PREFIX}job:{job_id}"


def idempotency_key(key: str) -> str:
    """Key that remembers which job was created for a caller's idempotency key."""
    return f"{PREFIX}idempotency:{key}"
