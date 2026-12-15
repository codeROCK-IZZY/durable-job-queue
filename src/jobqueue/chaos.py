"""Chaos evaluation: thousands of "charge this order" jobs, 16 workers, injected failures.

Faults (seeded):
- 5% of first attempts: the worker crashes right after charging, before marking the job done.
- 2% of first attempts: the worker stalls past its lease after charging, then tries to finish anyway.
- 10% of first attempts: a transient error before charging (the retry succeeds).
- 1% of jobs: poison, they fail every time and must end in the dead-letter state.

Each configuration removes one safeguard. The score: jobs lost, orders charged more than once, stale
writes (a worker whose lease had expired still managed to record the outcome), dead letters, throughput.
"""

from __future__ import annotations

import random
import threading
import time
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any

import psycopg

from .queue import Job, Queue, enqueue, install

CHARGES = """
CREATE TABLE IF NOT EXISTS charges (
    id       bigserial PRIMARY KEY,
    order_id int NOT NULL,
    job_id   bigint NOT NULL,
    attempt  int NOT NULL
);
"""


class Crash(Exception):
    """The worker process dies: nothing after this point happens."""


@dataclass(frozen=True)
class Config:
    name: str
    claim_mode: str = "skip-locked"
    fencing: bool = True
    effect_once: bool = True
    reaper: bool = True


CONFIGS = [
    Config("full design"),
    Config("without effect_once (at-least-once delivery only)", effect_once=False),
    Config("without SKIP LOCKED (read, then claim)", claim_mode="read-then-claim", effect_once=False),
    Config("without fencing tokens", fencing=False),
    Config("without the lease reaper", reaper=False),
]


def fresh_db(admin_dsn: str, name: str) -> str:
    with psycopg.connect(admin_dsn, autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
        c.execute(f"CREATE DATABASE {name}")
    return admin_dsn.rsplit("/", 1)[0] + "/" + name


def run(admin_dsn: str, cfg: Config, jobs: int = 3000, workers: int = 16, seed: int = 11, timeout_s: float = 90) -> dict[str, Any]:
    dsn = fresh_db(admin_dsn, "jobqueue_chaos")
    rng = random.Random(seed)
    lease = timedelta(milliseconds=800)
    q = Queue(dsn, lease=lease, claim_mode=cfg.claim_mode, fencing=cfg.fencing)
    with psycopg.connect(dsn) as c:
        install(c)
        c.execute(CHARGES)
        plan: dict[int, str] = {}
        for i in range(jobs):
            r = rng.random()
            fault = "poison" if r < 0.01 else "crash" if r < 0.06 else "stall" if r < 0.08 else "transient" if r < 0.18 else ""
            jid = enqueue(c, "charge", {"order": i, "fault": fault}, max_attempts=4)
            assert jid is not None
            plan[jid] = fault
        c.commit()

    stale_writes = 0
    crashes = 0
    lock = threading.Lock()
    stop = threading.Event()
    started = time.perf_counter()

    def handle(conn: psycopg.Connection[Any], job: Job) -> None:
        nonlocal stale_writes, crashes
        fault = job.payload["fault"]
        first = job.attempts == 1
        if fault == "poison" or (fault == "transient" and first):
            raise RuntimeError(f"{fault} failure")
        if not cfg.effect_once or job.effect_once(conn, f"charge:{job.payload['order']}"):
            conn.execute(
                "INSERT INTO charges (order_id, job_id, attempt) VALUES (%s, %s, %s)", (job.payload["order"], job.id, job.attempts)
            )
        conn.commit()  # the charge is durable before the job is marked done
        if fault == "crash" and first:
            with lock:
                crashes += 1
            raise Crash()
        if fault == "stall" and first:
            time.sleep(lease.total_seconds() * 2.5)  # lease expires; another worker takes over
        ok = q.complete(conn, job)
        current = conn.execute("SELECT attempts FROM jobs WHERE id = %s", (job.id,)).fetchone()
        conn.commit()
        if ok and current and current[0] != job.attempts:
            with lock:
                stale_writes += 1

    def worker(wid: str) -> None:
        conn = q.connect()
        while not stop.is_set():
            claimed = q.claim(conn, wid, 1)
            if not claimed:
                time.sleep(0.01)
                continue
            job = claimed[0]
            try:
                handle(conn, job)
            except Crash:
                conn.close()  # the process died; a replacement starts with a new connection
                conn = q.connect()
            except Exception as e:
                conn.rollback()
                q.fail(conn, job, str(e), base=0.02)
        conn.close()

    def reaper() -> None:
        conn = q.connect()
        while not stop.is_set():
            q.reap(conn)
            time.sleep(0.2)
        conn.close()

    threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(workers)]
    if cfg.reaper:
        threads.append(threading.Thread(target=reaper))
    for t in threads:
        t.start()
    with psycopg.connect(dsn) as c:
        while time.perf_counter() - started < timeout_s:
            s = q.stats(c)
            if s.get("queued", 0) == 0 and s.get("running", 0) == 0:
                break
            if not cfg.reaper and s.get("queued", 0) == 0:
                time.sleep(3)  # give stalled workers time; stuck jobs stay stuck without a reaper
                break
            time.sleep(0.2)
        elapsed = time.perf_counter() - started
        stop.set()
        for t in threads:
            t.join()
        s = q.stats(c)
        dup = c.execute("SELECT count(*) FROM (SELECT order_id FROM charges GROUP BY order_id HAVING count(*) > 1) x").fetchone()
        charged = c.execute("SELECT count(DISTINCT order_id) FROM charges").fetchone()
        lat = c.execute(
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at)),"
            " percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at)) FROM jobs WHERE status = 'done'"
        ).fetchone()
    poison = sum(1 for f in plan.values() if f == "poison")
    return {
        "config": cfg.name,
        "jobs": jobs,
        "done": s.get("done", 0),
        "dead": s.get("dead", 0),
        "poison_jobs": poison,
        "lost": s.get("queued", 0) + s.get("running", 0),
        "orders_charged_twice_or_more": int(dup[0]) if dup else 0,
        "orders_charged": int(charged[0]) if charged else 0,
        "stale_writes": stale_writes,
        "crashes": crashes,
        "seconds": round(elapsed, 1),
        "jobs_per_second": round(s.get("done", 0) / elapsed),
        "p50_s": round(float(lat[0] or 0), 2) if lat else None,
        "p95_s": round(float(lat[1] or 0), 2) if lat else None,
    }


def evaluate(admin_dsn: str, jobs: int = 3000) -> list[dict[str, Any]]:
    return [run(admin_dsn, replace(c), jobs=jobs) for c in CONFIGS]
