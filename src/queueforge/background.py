"""Run a small task again and again in a background thread."""

import logging
import threading
from collections.abc import Callable

logger = logging.getLogger("queueforge.worker")


def run_repeatedly(
    task: Callable[[], None], every_seconds: float, stop: threading.Event
) -> threading.Thread:
    """Start a thread that calls task until stop is set."""

    def loop() -> None:
        # wait() returns False when the time passes and True as soon as stop is set
        while not stop.wait(every_seconds):
            try:
                task()
            except Exception as error:
                # An uncaught error would end this thread silently while the worker kept going
                logger.error("%s error: %s", task.__name__, error)

    # daemon=True means a stuck thread can never keep the process alive
    thread = threading.Thread(target=loop, daemon=True)
    thread.start()
    return thread
