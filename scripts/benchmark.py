"""Measure throughput, crash recovery and retries. Results are in docs/BENCHMARKS.md.

Run from the project folder: python scripts/benchmark.py
"""

import json
import re
import statistics
import threading
import time

from stack import Stack

ECHO_JOBS = 3000
RUNS = 3


def drain(stack: Stack, count: int, job_type: str, payload: dict, max_attempts: int) -> dict:
    output = stack.python(
        "drain.py", str(count), job_type, json.dumps(payload), str(max_attempts)
    )
    return json.loads(output)


def measure_throughput(stack: Stack) -> None:
    print(f"\n1. Time to finish {ECHO_JOBS} echo jobs, {RUNS} runs each")
    for workers in (1, 2, 4):
        stack.scale(workers)
        time.sleep(3)
        runs = [drain(stack, ECHO_JOBS, "echo", {"n": 1}, 3) for _ in range(RUNS)]
        rates = [round(ECHO_JOBS / run["seconds"]) for run in runs]
        lost = sum(run["lost"] for run in runs)
        print(
            f"   {workers} worker(s): {statistics.median(rates)} jobs/s median, "
            f"runs {rates}, lost {lost}",
            flush=True,
        )


def measure_crash(stack: Stack) -> None:
    print("\n2. 1000 jobs of 50 ms on 4 workers, one worker killed (kill -9) after 4 s")
    results = []
    batch = threading.Thread(
        target=lambda: results.append(drain(stack, 1000, "sleep", {"seconds": 0.05}, 3))
    )
    batch.start()
    # Creating the jobs takes a moment, so wait until the workers have really begun
    while int(stack.redis("LLEN qf:processing")[0]) < 4:
        time.sleep(0.1)
    time.sleep(4)
    victim = stack.compose("ps", "worker", "-q").split()[0]
    stack.kill_worker(victim)
    batch.join()
    print(f"   {results[0]}", flush=True)


def measure_retries(stack: Stack) -> None:
    print("\n3. 300 flaky jobs that fail 30% of the time, 4 attempts, 4 workers")
    stack.scale(4)
    time.sleep(3)
    print(f"   {drain(stack, 300, 'flaky', {'fail_probability': 0.3}, 4)}", flush=True)


def main() -> None:
    stack = Stack("queueforge-bench")
    print("Starting a separate copy of queueforge...")
    try:
        stack.start(workers=1)
        measure_throughput(stack)
        measure_crash(stack)
        measure_retries(stack)
        logs = stack.compose("logs", "worker", "--no-log-prefix")
        print(f"\nRedis errors logged by workers: {len(re.findall('redis error', logs))}")
    finally:
        print("Removing the separate copy...")
        stack.remove()


if __name__ == "__main__":
    main()
