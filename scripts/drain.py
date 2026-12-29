"""Measure how long the running workers need to finish a batch of jobs.

benchmark.py runs this inside the API container, next to Redis.
Arguments: number of jobs, job type, payload as JSON, max attempts.
"""

import json
import sys
import time
from collections import Counter

from queueforge import keys, queue
from queueforge.redis_client import create_redis_client

count, job_type, payload, max_attempts = (
    int(sys.argv[1]), sys.argv[2], json.loads(sys.argv[3]), int(sys.argv[4])
)
client = create_redis_client()

# Prepare everything first, parked an hour in the future, so that creating the jobs
# is not part of the measurement
job_ids = [
    queue.enqueue(client, job_type, payload, max_attempts, delay_seconds=3600).id
    for _ in range(count)
]
for start in range(0, count, 1000):
    client.lpush("bench:ready", *job_ids[start : start + 1000])
done_before = int(client.get(keys.DONE_COUNT) or 0)
dead_before = client.llen(keys.DEAD)

# Then hand all of them to the waiting workers at one moment
with client.pipeline(transaction=True) as pipe:
    pipe.delete(keys.DELAYED)
    pipe.rename("bench:ready", keys.WAITING)
    pipe.execute()
started = time.perf_counter()

while True:
    finished = (
        int(client.get(keys.DONE_COUNT) or 0) - done_before
        + client.llen(keys.DEAD) - dead_before
    )
    if finished >= count or time.perf_counter() - started > 120:
        break
    time.sleep(0.005)
seconds = time.perf_counter() - started

jobs = [queue.get_job(client, job_id) for job_id in job_ids]
statuses = Counter(job.status.value for job in jobs)
print(json.dumps({
    "seconds": round(seconds, 2),
    "done": statuses["done"],
    "dead": statuses["dead"],
    "lost": count - statuses["done"] - statuses["dead"],
    "done_after_a_failure": sum(j.status == "done" and j.attempts > 0 for j in jobs),
    "recovered_from_crash": sum("Lease expired" in (j.last_error or "") for j in jobs),
}))
