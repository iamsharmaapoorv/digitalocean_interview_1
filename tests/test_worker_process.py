"""Exercise the actual CLI, database leases, POSIX signals and handler processes."""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from jobqueue import scheduler, store

OWNER = "worker-tests"


@contextmanager
def worker(**overrides):
    env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
           "WORKER_SLOTS": "1", "LEASE_SECONDS": "1.5", "POLL_SECONDS": "0.05",
           "HEALTH_PORT": "", "WORKER_SHUTDOWN_SECONDS": "0.25", **overrides}
    proc = subprocess.Popen([sys.executable, "-m", "jobqueue.worker"], env=env)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)


def wait_for(check, proc=None, timeout=12):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc:
            assert proc.poll() is None, f"worker exited with {proc.returncode}"
        value = check()
        if value:
            return value
        time.sleep(0.04)
    raise AssertionError(f"condition not met within {timeout}s: {check!r}")


def submit(db, handler, payload=None, **options):
    spec = {"handler": handler, "payload": payload or {}, "max_retries": 0,
            "timeout_seconds": 10, "backoff_base": 0, "backoff_cap": 0, **options}
    return store.submit(db, OWNER, spec, None)["id"]


def state(db, job_id, target):
    row = store.get(db, OWNER, job_id)
    return row if row["state"] == target else None


def attempts(row):
    return [attempt["outcome"] for attempt in row["attempts"]]


def test_real_worker_timeouts_retries_and_permanent_failures(db):
    slow = submit(db, "sleep", {"seconds": 60}, timeout_seconds=0.25, max_retries=1)
    retry = submit(db, "fail", {"permanent": False}, max_retries=1)
    permanent = submit(db, "fail", {"permanent": True}, max_retries=4)
    with worker(WORKER_SLOTS="2") as proc:
        for job_id, expected in ((slow, "timeout"), (retry, "transient")):
            row = wait_for(lambda: state(db, job_id, "dead_lettered"), proc)
            assert row["attempt_count"] == 2
            assert attempts(row) == [expected, expected]
            assert row["last_error"]
        row = wait_for(lambda: state(db, permanent, "failed"), proc)
        assert attempts(row) == ["permanent"]


def test_sigkill_after_durable_effect_redelivers_exactly_one_local_effect(db):
    job_id = submit(db, "effect", {"pause_after": 60}, timeout_seconds=90, max_retries=1)
    with worker() as first:
        wait_for(lambda: db.execute("SELECT 1 FROM demo_effects WHERE job_id=%s",
                                    (job_id,)).fetchone(), first)
        token = db.execute("SELECT lease_token FROM jobs WHERE id=%s", (job_id,)).fetchone()["lease_token"]
        first.kill()  # No graceful cleanup or ack; first handler is still paused.
        first.wait(timeout=3)
    wait_for(lambda: db.execute("SELECT 1 FROM jobs WHERE id=%s AND lease_expires_at<=clock_timestamp()",
                                (job_id,)).fetchone())
    # Expiry alone fences writes, even before a reaper replaces the old token.
    assert not store.finish(db, job_id, token, "success", result={"stale": True})
    with worker() as replacement:
        row = wait_for(lambda: state(db, job_id, "succeeded"), replacement)
    assert row["result"] == {"job_id": str(job_id)}
    assert attempts(row) == ["lease_expired", "success"]
    assert row["attempts"][0]["worker_id"] != row["attempts"][1]["worker_id"]
    assert db.execute("SELECT count(*) AS n FROM demo_effects WHERE job_id=%s",
                      (job_id,)).fetchone()["n"] == 1


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def health(port, path):
    try:
        with urlopen(f"http://127.0.0.1:{port}/health/{path}", timeout=0.5) as res:
            return res.status, json.load(res)
    except HTTPError as exc:
        with exc:
            return exc.code, json.load(exc)
    except (TimeoutError, URLError):
        return None


def test_busy_slot_renews_while_reaping_scheduling_and_reporting_health(db):
    active = submit(db, "sleep", {"seconds": 60}, timeout_seconds=90)
    port = free_port()
    with worker(HEALTH_PORT=str(port)) as proc:
        wait_for(lambda: state(db, active, "running"), proc)
        first_lease = db.execute("SELECT lease_expires_at AS t FROM jobs WHERE id=%s",
                                 (active,)).fetchone()["t"]
        orphan = submit(db, "echo")
        assert store.claim(db, "disappeared-worker", 0.1)["id"] == orphan
        schedule = scheduler.create(db, OWNER, "* * * * *", {"handler": "echo", "payload": {}})
        db.execute("UPDATE schedules SET next_run_at=clock_timestamp()-interval '2 minutes' WHERE id=%s",
                   (schedule["id"],))
        assert attempts(wait_for(lambda: state(db, orphan, "dead_lettered"), proc)) == ["lease_expired"]
        wait_for(lambda: db.execute("SELECT 1 FROM jobs WHERE schedule_id=%s AND state='queued'",
                                    (schedule["id"],)).fetchone(), proc)
        wait_for(lambda: db.execute("SELECT 1 FROM worker_heartbeats WHERE slots=1 AND busy=1").fetchone(), proc)
        wait_for(lambda: db.execute("SELECT 1 FROM jobs WHERE id=%s AND lease_expires_at > %s",
                                    (active, first_lease)).fetchone(), proc)
        assert health(port, "ready") == (200, {"ready": True, "slots": 1, "busy": 1})
        proc.terminate()
        assert proc.wait(timeout=5) == 0  # Long child cannot keep the worker alive.
    assert state(db, active, "running")["attempt_count"] == 1  # Recovery owns the abandoned attempt.


def test_sigterm_drains_active_job_without_claiming_another(db):
    active = submit(db, "effect", {"pause_after": 0.8})
    with worker(WORKER_SHUTDOWN_SECONDS="4") as proc:
        wait_for(lambda: db.execute("SELECT 1 FROM demo_effects WHERE job_id=%s",
                                    (active,)).fetchone(), proc)
        proc.terminate()
        queued = submit(db, "echo")
        assert proc.wait(timeout=6) == 0
    assert attempts(state(db, active, "succeeded")) == ["success"]
    assert state(db, queued, "queued")["attempt_count"] == 0


def test_database_outage_is_unready_but_worker_is_live_and_stoppable():
    port = free_port()
    with worker(HEALTH_PORT=str(port), DATABASE_URL="postgresql://unused@127.0.0.1:1/missing") as proc:
        assert wait_for(lambda: health(port, "live"), proc)[0] == 200
        assert health(port, "ready")[0] == 503
        proc.terminate()
        assert proc.wait(timeout=6) == 0
