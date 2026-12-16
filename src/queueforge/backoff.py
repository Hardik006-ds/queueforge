"""How long to wait before retrying a failed job."""

# Jitter adds up to 25% to the wait
JITTER_FRACTION = 0.25


def retry_delay(
    attempts: int, base_delay: float, max_delay: float, random_value: float
) -> float:
    """Seconds to wait after the given number of failed attempts (1 or more).

    The wait doubles after each failure, which gives a struggling service time to recover.
    Jitter spreads out jobs that failed together, so they do not all retry at once.

    random_value is a number from 0 to 1. The caller supplies it, so this function
    always gives the same output for the same input and is easy to test.
    """
    delay = base_delay * 2 ** (attempts - 1)
    jitter = delay * JITTER_FRACTION * random_value
    return min(delay + jitter, max_delay)
