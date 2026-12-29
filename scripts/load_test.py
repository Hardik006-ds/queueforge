"""Send jobs to the API at a steady rate and check that all of them finish.

Run from the project folder: python scripts/load_test.py
"""

import json
import sys
import time

from stack import API_PORT, Stack

USERS = 10
DURATION_SECONDS = 30
WORKERS = 2


def main() -> int:
    stack = Stack("queueforge-load")
    print(f"Starting a separate copy of queueforge with {WORKERS} workers on port {API_PORT}...")
    try:
        stack.start(workers=WORKERS)
        time.sleep(2)
        print(f"Sending jobs for {DURATION_SECONDS}s...")
        output = stack.compose(
            "--profile", "load", "run", "--rm", "-T", "locust",
            "--users", str(USERS), "--spawn-rate", str(USERS),
            "--run-time", f"{DURATION_SECONDS}s", "--json",
        )
        result = json.loads(output)[0]
        time.sleep(2)
        done, waiting, processing = stack.redis(
            "GET qf:stats:done", "LLEN qf:waiting", "LLEN qf:processing"
        )

        times = sorted((float(ms), count) for ms, count in result["response_times"].items())
        requests = result["num_requests"]
        print(f"requests:  {requests} ({result['num_failures']} failed)")
        print(f"rate:      {requests / DURATION_SECONDS:.1f} per second")
        p50, p95 = percentile(times, 0.5), percentile(times, 0.95)
        print(f"response:  p50 {p50:.0f} ms, p95 {p95:.0f} ms")
        print(f"jobs done: {done}, still waiting: {waiting}, processing: {processing}")
        return 0 if int(done) == requests and result["num_failures"] == 0 else 1
    finally:
        print("Removing the separate copy...")
        stack.remove()


def percentile(times: list[tuple[float, int]], fraction: float) -> float:
    """The response time that this fraction of requests stayed within."""
    target = sum(count for _, count in times) * fraction
    seen = 0
    for milliseconds, count in times:
        seen += count
        if seen >= target:
            return milliseconds
    return 0.0


if __name__ == "__main__":
    sys.exit(main())
