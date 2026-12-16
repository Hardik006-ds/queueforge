import pytest

from queueforge.backoff import retry_delay


@pytest.mark.parametrize(
    ("attempts", "expected"),
    [(1, 2), (2, 4), (3, 8), (4, 16), (5, 32)],
)
def test_wait_doubles_after_each_failure(attempts, expected):
    delay = retry_delay(attempts, base_delay=2, max_delay=60, random_value=0)
    assert delay == expected


@pytest.mark.parametrize(
    ("random_value", "expected"),
    [(0, 8), (0.5, 9), (1, 10)],
)
def test_jitter_adds_up_to_25_percent(random_value, expected):
    delay = retry_delay(3, base_delay=2, max_delay=60, random_value=random_value)
    assert delay == expected


def test_wait_never_goes_above_the_maximum():
    # Without the limit, attempt 20 would wait more than 12 days
    assert retry_delay(20, base_delay=2, max_delay=60, random_value=0) == 60


def test_jitter_cannot_push_the_wait_above_the_maximum():
    # 32 seconds plus 25% is 40, which is over this maximum of 35
    assert retry_delay(5, base_delay=2, max_delay=35, random_value=1) == 35
