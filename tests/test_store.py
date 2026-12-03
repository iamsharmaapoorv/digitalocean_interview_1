from __future__ import annotations

import multiprocessing
import os
import subprocess
import sys
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from jobqueue import scheduler, store
from jobqueue.migrate import migrate


SPEC = {
    "handler": "echo", "payload": {"a": 1, "b": [2, 3]}, "priority": 2,
    "max_retries": 1, "timeout_seconds": 10, "backoff_base": 0, "backoff_cap": 0,
    "run_at": None,
}


def _dsn(db):
    return make_conninfo(db.info.dsn, password=db.info.password)


def _init_racer(dsn, barrier):
    global _RACER_DSN, _BARRIER
    _RACER_DSN, _BARRIER = dsn, barrier


def _compete(action, args):
    # Each contender has its own OS process, backend session and transaction.
    with psycopg.connect(_RACER_DSN, autocommit=True, row_factory=dict_row,
                         options="-c statement_timeout=7000") as conn:
        _BARRIER.wait(timeout=20)
        if action == "bootstrap":
            conn.execute("SELECT set_config('search_path', %s, false)", (args[0],))
            return migrate(conn)
        operation = {"claim": store.claim, "cancel": store.cancel, "submit": store.submit,
                     "tick": scheduler.tick, "reap": store.reap}[action]
        try:
            return operation(conn, *args)
        except store.Conflict:
            return "conflict"


def _race(db, *actions):
    ctx = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=len(actions), mp_context=ctx, initializer=_init_racer,
                             initargs=(_dsn(db), ctx.Barrier(len(actions)))) as pool:
        futures = [pool.submit(_compete, action, args) for action, args in actions]
        return [f.result(timeout=30) for f in futures]


def _expire(db, id):
    db.execute("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = %s",
               (id,))


def test_submission_is_durable_only_on_caller_commit(db):
    with psycopg.connect(_dsn(db), row_factory=dict_row) as writer:
        row = store.submit(writer, "a", SPEC, "key")
        assert store.get(db, "a", row["id"]) is None
        writer.rollback()
        assert store.get(db, "a", row["id"]) is None
        committed = store.submit(writer, "a", SPEC, "key")
    assert store.get(db, "a", committed["id"])["state"] == "queued"
    assert store.get(db, "b", committed["id"]) is None
    assert store.cancel(db, "b", committed["id"]) is None


def test_ingestion_race_semantic_keys_and_owner_scope(db):
    spec = dict(SPEC, run_at="2025-01-01T00:00:00Z")
    same = dict(spec, payload={"b": [2.0, 3], "a": 1}, run_at="2025-01-01T01:00:00+01:00")
    a, b = _race(db, ("submit", ("a", spec, "k")), ("submit", ("a", same, "k")))
    assert a["id"] == b["id"]
    for changed in ({"max_retries": 2}, {"payload": {"a": 2}}, {"run_at": None},
                    {"timeout_seconds": 20}, {"priority": 3}, {"handler": "other"}):
        with pytest.raises(store.Conflict):
            store.submit(db, "a", dict(spec, **changed), "k")
    assert store.submit(db, "b", spec, "k")["id"] != a["id"]
    assert store.submit(db, "a", spec, None)["id"] != store.submit(db, "a", spec, None)["id"]


def test_priority_fifo_delays_and_depth(db):
    future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    later = store.submit(db, "a", dict(SPEC, priority=9, run_at=future))
    low = store.submit(db, "a", dict(SPEC, priority=1))
    first = store.submit(db, "a", SPEC)
    second = store.submit(db, "a", SPEC)
    before = store.depth(db)
    assert (before["ready"], before["delayed"], before["running"]) == (3, 1, 0)
    assert before["oldest_ready_seconds"] >= 0
    assert [store.claim(db, "w", 30)["id"] for _ in range(3)] == [first["id"], second["id"], low["id"]]
    assert store.claim(db, "w", 30) is None
    assert store.depth(db) == {"ready": 0, "delayed": 1, "running": 3, "oldest_ready_seconds": 0}
    assert store.cancel(db, "a", later["id"])["state"] == "cancelled"
    with pytest.raises(store.Conflict):
        store.cancel(db, "a", later["id"])
    with pytest.raises(store.Conflict):
        store.cancel(db, "a", low["id"])


def test_simultaneous_workers_claim_once(db):
    row = store.submit(db, "a", SPEC)
    contenders = _race(db, ("claim", ("w1", 30)), ("claim", ("w2", 30)))
    assert [j["id"] for j in contenders if j] == [row["id"]]
    assert len(store.get(db, "a", row["id"])["attempts"]) == 1


def test_locked_high_priority_skipped_and_rollback_restores_attempt(db):
    first = store.submit(db, "a", dict(SPEC, priority=9))
    second = store.submit(db, "a", SPEC)
    with psycopg.connect(_dsn(db), row_factory=dict_row) as held:
        assert store.claim(held, "w1", 30)["id"] == first["id"]
        assert store.get(db, "a", first["id"])["attempts"] == []
        assert store.claim(db, "w2", 30)["id"] == second["id"]
        held.rollback()
    job = store.claim(db, "w3", 30)
    assert (job["id"], job["attempt_count"]) == (first["id"], 1)


def test_cancel_claim_race_agrees_with_durable_state(db):
    id = store.submit(db, "a", SPEC)["id"]
    claimed, cancelled = _race(db, ("claim", ("w", 30)), ("cancel", ("a", id)))
    job = store.get(db, "a", id)
    if job["state"] == "cancelled":
        assert claimed is None and cancelled["state"] == "cancelled"
        assert job["attempt_count"] == 0 and not job["attempts"]
    else:
        assert claimed["id"] == id and cancelled == "conflict"
        assert job["state"] == "running" and job["attempt_count"] == 1


@pytest.mark.parametrize("attempt,base,cap,bound", [
    (1, 3, 10, 3), (2, 3, 10, 6), (3, 3, 10, 10), (100_000, 3, 10, 10),
    (1, 0, 10, 0), (1, 3, 0, 0),
])
def test_full_jitter_bounds(attempt, base, cap, bound):
    for fraction in (0, 0.25, 1):
        def fixed(low, high):
            assert (low, high) == (0, bound)
            return low + fraction * (high - low)
        assert store.retry_delay(attempt, base, cap, uniform=fixed) == fraction * bound


def test_retry_delay_is_persisted_and_does_not_change_idempotency(db, monkeypatch):
    spec = dict(SPEC, backoff_base=4, backoff_cap=10)
    monkeypatch.setattr(store, "retry_delay", lambda attempt, base, cap: 2.5)
    id = store.submit(db, "a", spec, "k")["id"]
    attempt = store.claim(db, "w", 30)
    assert store.finish(db, id, attempt["token"], "transient", error="upstream busy")
    again = store.submit(db, "a", spec, "k")
    assert again["id"] == id and again["state"] == "queued" and again["finished_at"] is None
    history = db.execute("SELECT outcome, retry_at, finished_at FROM job_attempts WHERE job_id = %s",
                         (id,)).fetchone()
    assert again["run_at"] == history["retry_at"]
    assert history["outcome"] == "transient"
    assert history["retry_at"] - history["finished_at"] == timedelta(seconds=2.5)
    assert store.claim(db, "w", 30) is None


@pytest.mark.parametrize("outcome,final", [
    ("timeout", "dead_lettered"), ("transient", "dead_lettered"), ("permanent", "failed"),
    ("success", "succeeded"),
])
def test_terminal_outcomes_reject_replays(db, outcome, final):
    id = store.submit(db, "a", SPEC)["id"]
    attempt = store.claim(db, "w", 30)
    assert store.finish(db, id, attempt["token"], "transient", error="first")
    retry = store.claim(db, "w", 30)
    assert retry["attempt_count"] == 2 and retry["token"] != attempt["token"]
    assert store.finish(db, id, retry["token"], outcome, result={"ok": True}, error="second")
    assert not store.finish(db, id, retry["token"], "success", result={"overwritten": True})
    row = store.get(db, "a", id)
    assert (row["state"], row["attempt_count"]) == (final, 2)
    assert row["finished_at"] >= row["started_at"] >= row["created_at"]
    assert [i["outcome"] for i in row["attempts"]] == ["transient", outcome]
    if outcome == "success":
        assert row["result"] == {"ok": True}
    else:
        assert row["last_error"] == "second" and row["result"] is None


def test_permanent_failure_does_not_consume_retry_budget(db):
    id = store.submit(db, "a", SPEC)["id"]
    attempt = store.claim(db, "w", 30)
    assert store.finish(db, id, attempt["token"], "permanent", error="invalid input")
    job = store.get(db, "a", id)
    assert job["state"] == "failed" and job["attempt_count"] == 1
    assert store.claim(db, "w", 30) is None


def test_expired_leases_fenced_even_before_reaper_and_after_reclaim(db):
    id = store.submit(db, "a", SPEC)["id"]
    first = store.claim(db, "w1", 30)
    token = first["token"]
    assert not store.renew(db, id, uuid4(), 60)
    assert store.renew(db, id, token, 90)
    expires = db.execute("SELECT lease_expires_at FROM jobs WHERE id=%s", (id,)).fetchone()
    assert expires["lease_expires_at"] > first["lease_expires_at"]
    _expire(db, id)
    assert not store.renew(db, id, token, 30)
    assert not store.finish(db, id, token, "success", result={"stale": True})
    assert store.reap(db, limit=0) == 0
    assert sorted(_race(db, ("reap", ()), ("reap", ()))) == [0, 1]
    retry = store.claim(db, "w2", 30)
    assert retry["id"] == id and retry["token"] != token
    assert not store.finish(db, id, token, "permanent")
    assert not store.renew(db, id, token, 30)
    _expire(db, id)
    assert store.reap(db) == 1
    assert store.reap(db) == 0
    row = store.get(db, "a", id)
    assert row["state"] == "dead_lettered" and row["result"] is None
    assert [a["outcome"] for a in row["attempts"]] == ["lease_expired", "lease_expired"]


def test_concurrent_first_migrations_apply_exactly_once(db):
    schema = "bootstrap_" + uuid4().hex
    db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    versions = [r["version"] for r in db.execute("SELECT version FROM schema_migrations ORDER BY version")]
    assert versions
    assert sorted(_race(db, ("bootstrap", (schema,)), ("bootstrap", (schema,)))) == [[], versions]
    assert migrate(db) == []


def test_migration_cli_is_independent_of_cwd_and_detects_drift(db):
    env = dict(os.environ, DATABASE_URL=_dsn(db))
    result = subprocess.run([sys.executable, "-B", "-m", "jobqueue.migrate"], cwd="/", env=env,
                            capture_output=True, text=True, timeout=10, check=True)
    assert "up to date" in result.stdout
    with pytest.raises(RuntimeError, match="Applied migration changed"):
        with db.transaction():
            db.execute("UPDATE schema_migrations SET checksum = 'unexpected'")
            migrate(db)
    assert migrate(db) == []  # Test transaction rolled the simulated drift back.


def test_competing_schedulers_coalesce_years_into_one_precise_range(db):
    # Keep both processes away from a real slot boundary: two distinct slots
    # are legitimately materializable if the race itself spans that boundary.
    hour = (datetime.now(timezone.utc).hour + 12) % 24
    schedule = scheduler.create(db, "a", f"0 {hour} * * *", SPEC)
    first = datetime(2001, 1, 1, hour=hour, tzinfo=timezone.utc)
    db.execute("UPDATE schedules SET next_run_at = %s WHERE id = %s", (first, schedule["id"]))
    assert sorted(_race(db, ("tick", ()), ("tick", ()))) == [0, 1]
    jobs = db.execute("SELECT * FROM jobs WHERE schedule_id = %s", (schedule["id"],)).fetchall()
    assert len(jobs) == 1
    job = jobs[0]
    cursor = db.execute("SELECT * FROM schedules WHERE id = %s", (schedule["id"],)).fetchone()
    assert job["owner"] == "a" and job["payload"] == SPEC["payload"]
    assert job["run_at"] == cursor["last_scheduled_for"] == job["scheduled_for"]
    assert job["skipped_from"] == cursor["last_skipped_from"] == first
    assert job["scheduled_for"] + timedelta(days=1) == cursor["next_run_at"]
    assert job["scheduled_for"] <= job["created_at"] < cursor["next_run_at"]


def test_tick_rollback_replays_occurrence_and_disable_is_scoped(db):
    weekday = (datetime.now(timezone.utc).isoweekday() + 3) % 7
    schedule = scheduler.create(db, "a", f"0 0 * * {weekday}", SPEC)
    id = schedule["id"]
    first = schedule["next_run_at"] - timedelta(weeks=1)
    db.execute("UPDATE schedules SET next_run_at = %s WHERE id = %s", (first, id))
    with psycopg.connect(_dsn(db), row_factory=dict_row) as writer:
        assert scheduler.tick(writer) == 1
        assert db.execute("SELECT count(*) AS n FROM jobs").fetchone()["n"] == 0
        writer.rollback()
    assert scheduler.tick(db) == 1
    assert scheduler.tick(db) == 0
    job = db.execute("SELECT scheduled_for, skipped_from FROM jobs").fetchone()
    assert job == {"scheduled_for": first, "skipped_from": None}
    # Simulate a cursor restored to the same slot: unique occurrence remains authoritative.
    db.execute("UPDATE schedules SET next_run_at = %s WHERE id = %s", (first, id))
    assert scheduler.tick(db) == 0
    assert not scheduler.disable(db, "b", id)
    assert scheduler.disable(db, "a", id)
    db.execute("UPDATE schedules SET next_run_at = %s WHERE id = %s", (first, id))
    assert scheduler.tick(db) == 0


def test_schedule_is_utc_independent_of_database_session_timezone(db):
    db.execute("SET TIME ZONE 'America/New_York'")
    schedule = scheduler.create(db, "a", "15 9 * * *", SPEC)
    utc = schedule["next_run_at"].astimezone(timezone.utc)
    assert (utc.hour, utc.minute) == (9, 15)
    for invalid in ("0 0 31 2 *", "R * * * *", "* * * * * *"):
        with pytest.raises(ValueError):
            scheduler.create(db, "a", invalid, SPEC)
