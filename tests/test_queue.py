import os
import time
from datetime import timedelta

import psycopg
import pytest

from jobqueue.chaos import fresh_db
from jobqueue.queue import Queue, enqueue, install

ADMIN = os.environ.get("DATABASE_URL", "postgresql://ledger:ledger@127.0.0.1:55432/ledger")


@pytest.fixture
def q() -> Queue:
    try:
        dsn = fresh_db(ADMIN, "jobqueue_test")
    except psycopg.OperationalError as e:
        pytest.skip(f"PostgreSQL not available: {e}")
    with psycopg.connect(dsn) as c:
        install(c)
    return Queue(dsn, lease=timedelta(milliseconds=300))


def test_enqueue_is_part_of_the_callers_transaction(q: Queue) -> None:
    with q.connect() as c:
        enqueue(c, "email", {"to": "a"})
        c.rollback()
        enqueue(c, "email", {"to": "b"})
        c.commit()
        assert q.stats(c) == {"queued": 1}


def test_idempotency_key_deduplicates(q: Queue) -> None:
    with q.connect() as c:
        assert enqueue(c, "email", idempotency_key="welcome-42") is not None
        assert enqueue(c, "email", idempotency_key="welcome-42") is None
        c.commit()


def test_two_workers_never_claim_the_same_job(q: Queue) -> None:
    with q.connect() as c:
        for i in range(20):
            enqueue(c, "x", {"i": i})
        c.commit()
    a, b = q.connect(), q.connect()
    ids_a = {j.id for j in q.claim(a, "a", 15)}
    ids_b = {j.id for j in q.claim(b, "b", 15)}
    assert len(ids_a) + len(ids_b) == 20 and not ids_a & ids_b
    a.close()
    b.close()


def test_priority_and_delay(q: Queue) -> None:
    with q.connect() as c:
        low = enqueue(c, "x", priority=0)
        high = enqueue(c, "x", priority=10)
        enqueue(c, "x", priority=99, delay=timedelta(hours=1))
        c.commit()
        assert [j.id for j in q.claim(c, "w", 5)] == [high, low]


def test_fencing_rejects_a_stale_worker(q: Queue) -> None:
    with q.connect() as c:
        enqueue(c, "x")
        c.commit()
        stale = q.claim(c, "slow", 1)[0]
        time.sleep(0.4)
        assert q.reap(c) == 1
        fresh = q.claim(c, "fast", 1)[0]
        assert not q.complete(c, stale)
        c.rollback()
        assert q.complete(c, fresh)
        c.commit()
        assert q.stats(c) == {"done": 1}


def test_retries_then_dead_letter(q: Queue) -> None:
    with q.connect() as c:
        enqueue(c, "x", max_attempts=2)
        c.commit()
        job = q.claim(c, "w", 1)[0]
        assert q.fail(c, job, "boom", base=0.01) == "retry"
        time.sleep(0.05)
        job = q.claim(c, "w", 1)[0]
        assert q.fail(c, job, "boom again") == "dead"
        assert q.stats(c) == {"dead": 1}


def test_effect_once(q: Queue) -> None:
    with q.connect() as c:
        enqueue(c, "x")
        c.commit()
        job = q.claim(c, "w", 1)[0]
        assert job.effect_once(c, "charge:1")
        c.commit()
        assert not job.effect_once(c, "charge:1")
