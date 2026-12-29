"""Kill a worker in the middle of a job and watch another worker recover it.

Run from the project folder: python scripts/chaos_kill_worker.py
"""

import re
import sys
import time

from stack import LEASE_SECONDS, Stack

JOB_SECONDS = 4
GIVE_UP_AFTER_SECONDS = 60


def find_worker(stack: Stack, job_id: str) -> str:
    """Read the logs to see which worker started the job last."""
    logs = stack.compose("logs", "worker", "--no-log-prefix")
    started = sorted(line for line in logs.splitlines() if f"job={job_id} started" in line)
    return re.search(r"worker=(\w+)", started[-1])[1] if started else ""


def describe(stack: Stack, job_id: str) -> tuple[str, str]:
    """Return the job's status and a readable summary of where its id is right now."""
    status, attempts, waiting, processing, lease = stack.redis(
        f"HGET qf:job:{job_id} status",
        f"HGET qf:job:{job_id} attempts",
        "LLEN qf:waiting",
        "LLEN qf:processing",
        # Changes only when a lease is added or removed, unlike its deadline
        "ZCARD qf:leases",
    )
    where = f"waiting={waiting} processing={processing} leases={lease}"
    return status, f"status={status} attempts={attempts} {where}"


def main() -> int:
    stack = Stack("queueforge-chaos")
    print("Starting a separate copy of queueforge with 2 workers...")
    try:
        stack.start(workers=2)
        time.sleep(2)

        start = time.monotonic()

        def say(text: str) -> None:
            print(f"[{time.monotonic() - start:5.1f}s] {text}", flush=True)

        job_id = stack.create_job({"type": "sleep", "payload": {"seconds": JOB_SECONDS}})["id"]
        say(f"created a {JOB_SECONDS} second sleep job {job_id}")

        victim = ""
        while not victim:
            victim = find_worker(stack, job_id)
        say(f"worker {victim} started it: {describe(stack, job_id)[1]}")
        stack.kill_worker(victim)
        say(f"KILLED worker {victim} with kill -9. Its lease lasts up to {LEASE_SECONDS}s")

        last_summary = ""
        while time.monotonic() - start < GIVE_UP_AFTER_SECONDS:
            status, summary = describe(stack, job_id)
            if summary != last_summary:
                say(summary)
                last_summary = summary
            if status == "done":
                rescuer = find_worker(stack, job_id)
                say(f"finished by worker {rescuer}")
                # The job is in "waiting" too briefly to catch above, but the log shows it
                logs = stack.compose("logs", "worker", "--no-log-prefix")
                print("What the workers logged about this job:")
                for line in sorted(line for line in logs.splitlines() if job_id in line):
                    print("  " + line)
                recovered = rescuer != victim
                print("PASS: the job was recovered" if recovered else "FAIL: same worker?")
                return 0 if recovered else 1
            time.sleep(0.1)
        print("FAIL: the job was not finished in time")
        return 1
    finally:
        print("Removing the separate copy...")
        stack.remove()


if __name__ == "__main__":
    sys.exit(main())
