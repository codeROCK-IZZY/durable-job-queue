# Durable Job Queue (PostgreSQL)

A background-job queue built on PostgreSQL alone (no Redis, no broker) that **loses no jobs, runs
none twice at the same time, and charges every order exactly once**, even when workers crash mid-job,
stall past their lease, or hit failing dependencies. Chaos tests prove each guarantee by removing the
mechanism behind it.

[![CI](https://github.com/codeROCK-IZZY/durable-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/codeROCK-IZZY/durable-job-queue/actions/workflows/ci.yml)

**Stack:** Python 3.12+ · PostgreSQL 16/17 · psycopg 3 · pytest · ruff · mypy (strict) · GitHub Actions

## The problem

Every product has background work: sending emails, charging cards, generating reports. Using the
database you already have as the queue is attractive (one system to run, jobs enqueued in the same
transaction as the data that caused them), but the naive version fails in production. Two workers grab
the same job, a crashed worker's job is stuck forever, a slow worker that lost its lease overwrites
someone else's result, and a retry charges the customer twice.

## How it works

| guarantee | mechanism |
|---|---|
| a job is claimed by one worker at a time | `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED)`: concurrent workers skip rows being claimed |
| crashed workers do not lose jobs | each claim is a lease (`locked_until`); a reaper re-queues expired leases, or dead-letters after `max_attempts` |
| a stale worker cannot overwrite a newer attempt | `attempts` doubles as a fencing token; complete and fail require the token from the claim |
| side effects happen once under at-least-once delivery | `job.effect_once(conn, key)` records the effect under a unique key **in the same transaction as the effect** |
| jobs exist only if the business transaction commits | `enqueue(conn, ...)` uses the caller's connection and transaction |
| flaky dependencies do not cause storms | exponential backoff with jitter; poison jobs go to the dead-letter state |
| no duplicate jobs from retried requests | optional `idempotency_key`, unique per queue |

```python
with queue.connect() as conn:                      # producer
    conn.execute("INSERT INTO orders ...")
    enqueue(conn, "charge", {"order": 42}, idempotency_key="charge-42")
    conn.commit()                                  # order and job commit together

job = queue.claim(conn, worker="w1")[0]            # worker
if job.effect_once(conn, f"charge:{job.payload['order']}"):
    conn.execute("INSERT INTO charges ...")        # the side effect, same transaction
queue.complete(conn, job)                          # fenced by the claim's token
conn.commit()
```

## Results

From `jobqueue chaos` ([full report](eval/reports/evaluation.md)): 3,000 "charge this order" jobs, 16
workers, 0.8-second leases. 5% of first attempts crash right after charging, 2% stall past their lease,
10% fail transiently, and 1% are poison.

| configuration | jobs lost | orders charged more than once | stale writes | jobs/s |
|---|---|---|---|---|
| **full design** | **0** | **0** | **0** | 104 |
| without `effect_once` (at-least-once only) | 0 | 227 | 0 | 113 |
| read-then-claim instead of `SKIP LOCKED` (and no `effect_once`) | 0 | 2,883 | 0 | 38 |
| without fencing tokens | 0 | 0 | 73 | 96 |
| without the lease reaper | 154 | 0 | 0 | 87 |

Each row removes one mechanism and produces exactly the failure that mechanism exists to prevent. All 14
poison jobs ended in the dead-letter state in every run. Read-then-claim lets two workers take the same
job, so almost every order was processed twice, and it is three times slower because of the contention.

## Run it

```bash
docker run -d -e POSTGRES_USER=ledger -e POSTGRES_PASSWORD=ledger -e POSTGRES_DB=ledger -p 55432:5432 postgres:17-alpine
pip install -e ".[dev]"
pytest                          # 7 tests against PostgreSQL
jobqueue chaos --gate           # the chaos evaluation
```

`DATABASE_URL` (or `--dsn`) points at another server.

## Known limitations

- **Polling.** Idle workers poll every 10 ms; `LISTEN/NOTIFY` would cut idle load and pick-up latency.
- **Throughput** is bounded by one table's write rate (about 100 jobs a second per run here, with
  deliberately slow, chaos-heavy handlers on a laptop); very high-volume queues belong on a broker.
- **Effects outside the database** (a payment API) need the provider's own idempotency key;
  `effect_once` covers effects written to the same PostgreSQL database.
- **Crashes are simulated** by abandoning the job and its connection in a thread, not by killing a
  process.
- **No cron or recurring jobs**, and done jobs are not pruned.

## License

MIT
