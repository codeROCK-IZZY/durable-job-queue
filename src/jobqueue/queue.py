"""A durable job queue in PostgreSQL.

Guarantees, and how each is achieved:

- **No job is lost.** A job is a row. Workers take a *lease* (``locked_until``); if a worker dies, the
  reaper puts the job back once the lease expires.
- **No job runs twice at the same time.** Workers claim with ``FOR UPDATE SKIP LOCKED``: concurrent
  workers skip rows another worker is claiming instead of waiting or double-claiming.
- **A stale worker cannot overwrite a newer attempt.** Each claim increments ``attempts``, which acts as
  a fencing token: completing or failing requires the token the worker was given.
- **Effects happen once.** Delivery is at-least-once (a worker can crash after doing the work but before
  marking it done). ``Job.effect_once`` records a side effect under a unique key in the same transaction
  as the effect itself, so a retry finds it and skips it.
- **Enqueue is transactional.** ``enqueue`` takes the caller's connection: the job exists only if the
  caller's transaction commits (the transactional-outbox pattern without a separate outbox).
- Retries use exponential backoff with jitter; jobs that keep failing go to the dead-letter state.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id              bigserial PRIMARY KEY,
    queue           text NOT NULL DEFAULT 'default',
    kind            text NOT NULL,
    payload         jsonb NOT NULL DEFAULT '{}',
    status          text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'done', 'dead')),
    priority        int NOT NULL DEFAULT 0,
    run_at          timestamptz NOT NULL DEFAULT now(),
    attempts        int NOT NULL DEFAULT 0,
    max_attempts    int NOT NULL DEFAULT 5,
    locked_by       text,
    locked_until    timestamptz,
    idempotency_key text,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    UNIQUE (queue, idempotency_key)
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (queue, priority DESC, id) WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS jobs_leases ON jobs (locked_until) WHERE status = 'running';
CREATE TABLE IF NOT EXISTS job_effects (
    key        text PRIMARY KEY,
    job_id     bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
"""


def install(conn: psycopg.Connection[Any]) -> None:
    conn.execute(SCHEMA)
    conn.commit()


def enqueue(
    conn: psycopg.Connection[Any],
    kind: str,
    payload: dict[str, Any] | None = None,
    *,
    queue: str = "default",
    priority: int = 0,
    delay: timedelta | None = None,
    max_attempts: int = 5,
    idempotency_key: str | None = None,
) -> int | None:
    """Add a job inside the caller's transaction. Returns its id, or None if the key already exists."""
    row = conn.execute(
        """INSERT INTO jobs (queue, kind, payload, priority, run_at, max_attempts, idempotency_key)
           VALUES (%s, %s, %s, %s, now() + %s, %s, %s)
           ON CONFLICT (queue, idempotency_key) DO NOTHING RETURNING id""",
        (queue, kind, Jsonb(payload or {}), priority, delay or timedelta(0), max_attempts, idempotency_key),
    ).fetchone()
    return int(row[0]) if row else None


@dataclass
class Job:
    id: int
    kind: str
    payload: dict[str, Any]
    attempts: int  # also the fencing token for this claim
    max_attempts: int
    worker: str

    def effect_once(self, conn: psycopg.Connection[Any], key: str) -> bool:
        """Claim the right to perform a side effect. Call inside the transaction that performs it.

        Returns False if a previous attempt already performed (and committed) this effect.
        """
        row = conn.execute(
            "INSERT INTO job_effects (key, job_id) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING RETURNING key",
            (key, self.id),
        ).fetchone()
        return row is not None


class Queue:
    """``claim_mode`` and ``fencing`` exist for the evaluation's ablations; use the defaults."""

    def __init__(
        self,
        dsn: str,
        queue: str = "default",
        lease: timedelta = timedelta(seconds=30),
        claim_mode: str = "skip-locked",
        fencing: bool = True,
    ):
        self.dsn, self.queue, self.lease = dsn, queue, lease
        self.claim_mode, self.fencing = claim_mode, fencing

    def connect(self) -> psycopg.Connection[Any]:
        return psycopg.connect(self.dsn, autocommit=False)

    def claim(self, conn: psycopg.Connection[Any], worker: str, n: int = 1) -> list[Job]:
        if self.claim_mode == "skip-locked":
            sql = """
                UPDATE jobs SET status = 'running', locked_by = %(w)s, locked_until = now() + %(lease)s,
                       attempts = attempts + 1
                 WHERE id IN (SELECT id FROM jobs
                               WHERE queue = %(q)s AND status = 'queued' AND run_at <= now()
                               ORDER BY priority DESC, id LIMIT %(n)s
                               FOR UPDATE SKIP LOCKED)
             RETURNING id, kind, payload, attempts, max_attempts, priority"""
            rows = conn.execute(sql, {"w": worker, "lease": self.lease, "q": self.queue, "n": n}).fetchall()
        else:
            # The common first attempt: read candidates, then mark them. Two workers can read the same rows.
            ids = [
                r[0]
                for r in conn.execute(
                    "SELECT id FROM jobs WHERE queue = %s AND status = 'queued' AND run_at <= now() ORDER BY priority DESC, id LIMIT %s",
                    (self.queue, n),
                ).fetchall()
            ]
            rows = (
                conn.execute(
                    """UPDATE jobs SET status = 'running', locked_by = %s, locked_until = now() + %s, attempts = attempts + 1
                    WHERE id = ANY(%s) RETURNING id, kind, payload, attempts, max_attempts, priority""",
                    (worker, self.lease, ids),
                ).fetchall()
                if ids
                else []
            )
        conn.commit()
        # UPDATE ... RETURNING does not keep the subquery's order: restore priority order for the batch.
        rows = sorted(rows, key=lambda r: (-int(r[5]), int(r[0])))
        return [Job(int(r[0]), r[1], r[2], int(r[3]), int(r[4]), worker) for r in rows]

    def _fence(self, job: Job) -> tuple[str, tuple[Any, ...]]:
        if self.fencing:
            return " AND status = 'running' AND locked_by = %s AND attempts = %s", (job.worker, job.attempts)
        return "", ()

    def complete(self, conn: psycopg.Connection[Any], job: Job) -> bool:
        """Mark done in the caller's transaction (commit it together with the job's effects)."""
        cond, args = self._fence(job)
        cur = conn.execute(f"UPDATE jobs SET status = 'done', finished_at = now(), locked_by = NULL WHERE id = %s{cond}", (job.id, *args))
        return cur.rowcount == 1

    def fail(self, conn: psycopg.Connection[Any], job: Job, error: str, base: float = 0.05) -> str:
        """Schedule a retry with exponential backoff and jitter, or dead-letter the job."""
        cond, args = self._fence(job)
        if job.attempts >= job.max_attempts:
            cur = conn.execute(
                f"UPDATE jobs SET status = 'dead', last_error = %s, locked_by = NULL WHERE id = %s{cond}", (error[:2000], job.id, *args)
            )
            outcome = "dead"
        else:
            delay = timedelta(seconds=base * (2 ** (job.attempts - 1)) * random.uniform(0.5, 1.5))
            cur = conn.execute(
                f"UPDATE jobs SET status = 'queued', run_at = now() + %s, last_error = %s, locked_by = NULL WHERE id = %s{cond}",
                (delay, error[:2000], job.id, *args),
            )
            outcome = "retry"
        conn.commit()
        return outcome if cur.rowcount == 1 else "fenced"

    def heartbeat(self, conn: psycopg.Connection[Any], job: Job) -> bool:
        cur = conn.execute(
            "UPDATE jobs SET locked_until = now() + %s WHERE id = %s AND locked_by = %s AND attempts = %s",
            (self.lease, job.id, job.worker, job.attempts),
        )
        conn.commit()
        return cur.rowcount == 1

    def reap(self, conn: psycopg.Connection[Any]) -> int:
        """Return jobs whose lease expired (their worker died or stalled) to the queue, or dead-letter them."""
        cur = conn.execute(
            """UPDATE jobs SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
                       last_error = 'lease expired', locked_by = NULL
                 WHERE queue = %s AND status = 'running' AND locked_until < now()""",
            (self.queue,),
        )
        conn.commit()
        return cur.rowcount

    def stats(self, conn: psycopg.Connection[Any]) -> dict[str, int]:
        with conn.cursor(row_factory=dict_row) as cur:
            rows = cur.execute("SELECT status, count(*) AS n FROM jobs WHERE queue = %s GROUP BY status", (self.queue,)).fetchall()
        conn.commit()
        return {r["status"]: int(r["n"]) for r in rows}
