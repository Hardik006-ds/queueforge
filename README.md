# queueforge

A job queue built on Redis, with retries, exponential backoff, delayed jobs, a dead letter
list and crash recovery. Written in Python with FastAPI.

Slow or unreliable work, such as calling an AI model, should not make a web request wait.
With queueforge the API saves the work as a **job** and answers at once. Separate **worker**
processes run the jobs, try again when they fail, and take over when another worker crashes.

**Measured on a laptop** ([details](docs/BENCHMARKS.md)): 852 jobs per second with 4 workers,
and 0 of 1,000 jobs lost when a worker was killed with `kill -9` mid-run.

## Features

- **No lost jobs when a worker dies.** Workers hold a lease on each job and renew it. If a
  worker disappears, its lease expires and another worker runs the job.
- **Retries with exponential backoff and jitter**, so a struggling service gets time to recover.
- **Dead letter list.** Jobs that keep failing are kept for inspection and can be requeued.
- **Delayed jobs**, up to 30 days ahead.
- **Idempotency keys.** Sending the same request twice creates one job.
- **Clean shutdown.** A worker finishes its current job before it stops.
- **Scales by adding workers**: `--scale worker=3`.

## Run it

You need [Docker](https://docs.docker.com/get-docker/). In the project folder:

```
docker compose up -d --build --wait
```

Open http://localhost:8000/docs to try the API in your browser, or use the command line:

```
curl -X POST localhost:8000/jobs -H "Content-Type: application/json" -d '{"type": "echo", "payload": {"msg": "hello"}}'
curl localhost:8000/jobs/<id from the reply>
```

<details>
<summary>The same in Windows PowerShell</summary>

```powershell
$job = Invoke-RestMethod -Method Post http://localhost:8000/jobs -ContentType "application/json" -Body '{"type": "echo", "payload": {"msg": "hello"}}'
Invoke-RestMethod "http://localhost:8000/jobs/$($job.id)"
```

</details>

| What | Command | With make |
|---|---|---|
| Start with 3 workers | `docker compose up -d --build --wait --scale worker=3` | |
| Watch the workers | `docker compose logs -f worker` | |
| Run the tests | `docker compose run --build --rm tests` | `make test` |
| Kill a worker and watch the recovery | `python scripts/chaos_kill_worker.py` | `make chaos` |
| Load test | `python scripts/load_test.py` | `make load` |
| Benchmark | `python scripts/benchmark.py` | `make bench` |
| Stop (keeps the data) | `docker compose down` | `make down` |

The scripts need Python 3.11 or newer, but no packages. They run in a separate copy of the
project, and the tests use a separate Redis database, so neither touches your jobs.

## How it works

```mermaid
flowchart TB
    client([Client]) -->|POST /jobs| api[API]
    api --> waiting[("qf:waiting")]
    api -->|with delay_seconds| delayed[("qf:delayed")]
    waiting -->|BLMOVE| processing[("qf:processing<br/>and qf:leases")]
    processing -->|success| done([done])
    processing -->|failed, attempts left| delayed
    processing -->|out of attempts| dead[("qf:dead")]
    delayed -->|scheduler, when due| waiting
    processing -->|reaper, lease expired| waiting
    dead -->|requeue| waiting
```

Each worker process runs the job loop plus two background threads. The **scheduler** queues
delayed jobs that are due, and the **reaper** recovers jobs whose worker died.

| Redis key | Type | What it holds |
|---|---|---|
| `qf:job:{id}` | hash | One job: type, payload, status, attempts, result, last error and times |
| `qf:waiting` | list | Ids ready to run, oldest first |
| `qf:processing` | list | Ids being worked on |
| `qf:leases` | sorted set | Id and the time by which its worker must finish or renew |
| `qf:delayed` | sorted set | Id and the time when it should run |
| `qf:dead` | list | Ids of jobs that failed for good |
| `qf:idempotency:{key}` | string | The job created for a key. Expires after a day. |
| `qf:stats:done` | counter | Jobs finished successfully |

A job's `status` is `waiting`, `delayed`, `processing`, `retrying`, `done` or `dead`.

## API

| Request | What it does |
|---|---|
| `POST /jobs` | Create a job. Returns 201, or 200 if the idempotency key was already used. |
| `GET /jobs/{id}` | Read a job, including its status and result |
| `GET /dead?limit=50&offset=0` | List dead jobs, newest first |
| `POST /dead/{id}/requeue` | Give a dead job a fresh start |
| `GET /stats` | Count the jobs in each state |
| `GET /health` | 200 if Redis answers, otherwise 503 |

Fields for `POST /jobs`:

| Field | Required | Meaning |
|---|---|---|
| `type` | yes | Which handler runs the job: `echo`, `sleep`, `fail` or `flaky` (demo handlers) |
| `payload` | no | A JSON object passed to the handler |
| `max_attempts` | no | 1 to 20. The default is 3. |
| `delay_seconds` | no | Run the job later. At most 30 days. |
| `idempotency_key` | no | Repeating a key within a day returns the first job, even if the other fields differ |

Errors: 400 unknown job type, 404 no such job, 409 job is not dead, 422 invalid input,
503 Redis cannot be reached.

## Add your own job type

You do not need to change queueforge. Install it in your own project:

```
pip install "queueforge @ git+https://github.com/Hardik006-ds/queueforge@v0.1.0"
```

Then write a worker file that registers your functions and starts the worker:

```python
# my_worker.py
from queueforge import worker
from queueforge.handlers import PermanentError, register


def resize_image(payload):
    if "url" not in payload:
        raise PermanentError("url is missing")  # retrying cannot help
    ...  # any other exception means "try again later"
    return {"resized": True}  # saved as the job's result


if __name__ == "__main__":
    register("resize_image", resize_image)
    worker.main()
```

Run it with `python my_worker.py`, with `REDIS_URL` set to your Redis. `register` raises
`ValueError` if the name is already used, so one job type cannot silently replace another.

Add jobs from Python:

```python
from queueforge import queue
from queueforge.redis_client import create_redis_client

queue.enqueue(create_redis_client(), "resize_image", {"url": "..."}, max_attempts=3)
```

Queueforge's own `POST /jobs` rejects your job types, because the API is a separate process
that has not registered them.

**A handler must be safe to run twice.** Delivery is *at least once*: if a worker dies after
doing the work but before saving that it is done, the job runs again. Set a value instead of
adding to it, or check whether the work was already done.

## Design decisions

- **BLMOVE instead of BRPOP.** It moves the id from `waiting` to `processing` in one action,
  so the id is always in a list, even if the worker dies at that moment.
- **At least once, not exactly once.** If a worker disappears, nobody can know whether it
  finished. Running the job again is safer than losing it.
- **A token for every run.** A frozen worker can wake up after its job was given away. Redis
  accepts an outcome only with the latest token, so the old worker cannot overwrite the new one.
- **Lua scripts where a change depends on a check.** Several schedulers, reapers or people can
  act on the same job at once. A script checks and changes in one action, so only one wins.
  Plain MULTI/EXEC cannot decide anything in the middle.
- **Crashes count as attempts.** Otherwise a job that crashes its worker would do so forever.
- **Scheduler and reaper inside every worker.** No extra service to run, and no single one
  whose failure stops retries. The cost is a few small repeated queries every second.
- **Threads instead of asyncio.** Handlers stay plain functions, and one slow job per process
  is easy to reason about. More parallel work means more workers.

## Limitations

- **One Redis server.** If it is down, the queue stops. Data is on disk, but a sudden crash of
  Redis can lose about the last second of writes.
- **Not ready for Redis Cluster.** The scripts declare their keys, but a cluster also needs all
  keys of one script on the same node, which these names do not ensure.
- **Finished and dead jobs are kept forever**, so memory use grows with every job.
- **No login on the API**, and Redis has no password. Both are reachable only from your own
  computer by default. Do not put them on the internet like this.
- **Workers should have synchronized clocks**, because lease deadlines use the worker's clock.
- **A lost lease does not stop a running handler.** Its result is refused, but side effects
  such as a sent email have already happened.
- **No priorities.** Jobs run in the order in which they become ready.

## What I would build next

Automatic cleanup of old jobs, priorities, a metrics endpoint for Prometheus, tests that run
on every push, and several job threads per worker for jobs that mostly wait.

## Settings

Environment variables, all optional. See [`.env.example`](.env.example).

| Variable | Default | Meaning |
|---|---|---|
| `DEFAULT_MAX_ATTEMPTS` | 3 | Attempts when the job does not say |
| `RETRY_BASE_DELAY_SECONDS` | 2 | The first retry wait. It doubles each time. |
| `RETRY_MAX_DELAY_SECONDS` | 60 | The longest retry wait |
| `LEASE_SECONDS` | 30 | How long until a silent worker is presumed dead |
| `IDEMPOTENCY_WINDOW_SECONDS` | 86400 | How long an idempotency key is remembered |

## Project layout

| Path | What it is |
|---|---|
| `src/queueforge/api.py` | The HTTP endpoints |
| `src/queueforge/worker.py` | The worker loop, heartbeat, and retry or dead decision |
| `src/queueforge/queue.py` | Every read or change of a job in Redis |
| `src/queueforge/scripts.py` | The Lua scripts |
| `src/queueforge/scheduler.py`, `reaper.py` | The two background loops |
| `src/queueforge/handlers.py` | The job types |
| `tests/` | Tests against a real Redis |
| `scripts/`, `loadtest/` | Chaos test, benchmark and load test |
