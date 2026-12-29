# Benchmarks

Every number here was measured on 29 December 2026 on one laptop. Nothing is estimated.
Your numbers will differ.

## Machine

| | |
|---|---|
| CPU | AMD Ryzen 5 5500U, 6 cores, 12 threads |
| Memory | 15.3 GB, of which Docker could use 7.4 GB |
| System | Windows 10 Home (build 19045), Docker Desktop with WSL 2, Docker engine 29.10.1 |
| Software | Redis 7 with the append-only file on, Python 3.12 |

Redis, the API and all workers ran on this one laptop and shared its CPU.
Both scripts start a separate copy of the project, so they never touch your own jobs.

## 1. Throughput

`echo` jobs do no real work, so this measures the cost of the queue itself. 3,000 jobs were
prepared first and then handed to the waiting workers all at once. The clock ran from that
moment until the last job was finished. Each setup ran 3 times.

| Workers | Jobs per second (median) | All 3 runs | Compared to 1 worker | Lost jobs |
|---|---|---|---|---|
| 1 | 250 | 250, 247, 250 | 1.0x | 0 |
| 2 | 485 | 482, 486, 485 | 1.9x | 0 |
| 4 | 852 | 852, 843, 852 | 3.4x | 0 |

One job costs a worker about 4 ms: several trips to Redis, two log lines and a heartbeat
thread. For slow jobs, such as calling an AI model for 20 seconds, that cost does not matter.

## 2. Killing a worker

1,000 `sleep` jobs of 50 ms on 4 workers. After about 4 seconds, one worker was killed with
`kill -9`. The lease was 5 seconds (the normal default is 30).

| Jobs | Done | Dead | Lost | Recovered from the killed worker |
|---|---|---|---|---|
| 1,000 | 1,000 | 0 | **0** | 1 |

The killed worker was running one job. Its lease expired and another worker finished it.
The remaining 3 workers finished the batch, 17.1 seconds after it started.

## 3. Retries

300 `flaky` jobs that fail 30% of the time, with 4 attempts each, on 4 workers.

| Jobs | Done | Done after at least one failure | Dead | Lost |
|---|---|---|---|---|
| 300 | 299 | 80 | 1 | 0 |

It took 17.0 seconds, most of it waiting for retry delays. About 1 in 123 such jobs should
fail 4 times in a row, so between 2 and 3 dead jobs would be typical. This run had 1.

## 4. Steady load on the API

Locust simulated 10 users creating jobs for 30 seconds, with 2 workers running.

| Requests | Failed | Rate | Response time p50 | Response time p95 | Jobs done |
|---|---|---|---|---|---|
| 1,470 | 0 | 49.0 per second | 33 ms | 60 ms | 1,470 |

The target was 50 requests per second. This shows the API is stable at that rate. It does not
show its maximum, which was not measured. The API ran in development mode with one process.

## Run it yourself

From the project folder, with Docker running and Python 3.11 or newer installed:

```
python scripts/benchmark.py
python scripts/load_test.py
```

The first takes about 3.5 minutes and the second about 1 minute.
