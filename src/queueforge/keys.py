"""Every Redis key name in one place, so a typo cannot create a second queue."""

PREFIX = "qf:"

WAITING = PREFIX + "waiting"
PROCESSING = PREFIX + "processing"


def job_key(job_id: str) -> str:
    """Key of the hash that holds one job."""
    return f"{PREFIX}job:{job_id}"
