"""PostgreSQL queue operations. Use a short caller-owned transaction per operation."""

from __future__ import annotations

import math
import random
from contextlib import nullcontext
from uuid import uuid4

from psycopg.types.json import Jsonb


class Conflict(Exception):
    """The operation conflicts with an existing job or idempotency key."""


def _transaction(conn):
    # pool.connection() normally owns commit/rollback. Don't preempt that
    # contract by starting/committing a top-level conn.transaction() when idle.
    # Autocommit connections still need one transaction for compound operations.
    return conn.transaction() if conn.autocommit else nullcontext()


_PUBLIC = """
    id, owner, handler, payload, priority, max_retries, timeout_seconds,
    backoff_base, backoff_cap, state, run_at, created_at, updated_at, started_at,
    finished_at, attempt_count, result, last_error, schedule_id, scheduled_for,
    skipped_from
"""


def _spec_values(owner, spec: dict, key=None) -> dict:
    return {
        "owner": owner,
        "key": key,
        "handler": spec["handler"],
        "payload": Jsonb(spec.get("payload", {})),
        "priority": spec.get("priority", 0),
        "max_retries": spec.get("max_retries", 3),
        "timeout_seconds": spec.get("timeout_seconds", 30),
        "backoff_base": spec.get("backoff_base", 1),
        "backoff_cap": spec.get("backoff_cap", 60),
        "run_at": spec.get("run_at"),
    }


def _insert(conn, values, *, schedule_id=None, scheduled_for=None, skipped_from=None):
    target = "(owner, idempotency_key)" if schedule_id is None else "(schedule_id, scheduled_for)"
    return conn.execute(
        f"""INSERT INTO jobs (
                id, owner, idempotency_key, handler, payload, priority, max_retries,
                timeout_seconds, backoff_base, backoff_cap, requested_run_at, run_at,
                schedule_id, scheduled_for, skipped_from
            ) VALUES (
                %(id)s, %(owner)s, %(key)s, %(handler)s, %(payload)s, %(priority)s,
                %(max_retries)s, %(timeout_seconds)s, %(backoff_base)s, %(backoff_cap)s,
                %(run_at)s::timestamptz, COALESCE(%(scheduled_for)s::timestamptz,
                    %(run_at)s::timestamptz, statement_timestamp()),
                %(schedule_id)s, %(scheduled_for)s::timestamptz, %(skipped_from)s
            ) ON CONFLICT {target} DO NOTHING RETURNING {_PUBLIC}""",
        dict(values, id=uuid4(), schedule_id=schedule_id, scheduled_for=scheduled_for,
             skipped_from=skipped_from),
    ).fetchone()


def submit(conn, owner, spec: dict, key: str | None = None) -> dict:
    values = _spec_values(owner, spec, key)
    with _transaction(conn):
        row = _insert(conn, values)
        if row is not None:
            return row
        # A concurrent insert can win ON CONFLICT without being visible in
        # that statement's snapshot. Use a fresh READ COMMITTED statement.
        # Compare typed immutable inputs, not retry-adjusted run_at, JSON text,
        # or timestamp spellings. No write amplification on successful replays.
        row = conn.execute(
            f"""SELECT {_PUBLIC} FROM jobs
                WHERE owner = %(owner)s AND idempotency_key = %(key)s
                  AND handler = %(handler)s AND payload = %(payload)s
                  AND priority = %(priority)s AND max_retries = %(max_retries)s
                  AND timeout_seconds = %(timeout_seconds)s AND backoff_base = %(backoff_base)s
                  AND backoff_cap = %(backoff_cap)s
                  AND requested_run_at IS NOT DISTINCT FROM %(run_at)s::timestamptz""",
            values,
        ).fetchone()
        if row is None:
            raise Conflict("Idempotency key already used with a different submission")
        return row


def get(conn, owner, id) -> dict | None:
    return conn.execute(
        f"""SELECT {_PUBLIC}, COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'attempt_no', attempt_no, 'worker_id', worker_id, 'ready_at', ready_at,
                    'started_at', a.started_at, 'finished_at', a.finished_at,
                    'outcome', outcome, 'error', error, 'retry_at', retry_at
                ) ORDER BY attempt_no)
                FROM job_attempts a WHERE a.job_id = jobs.id
            ), '[]'::jsonb) AS attempts FROM jobs WHERE id = %s AND owner = %s""",
        (id, owner),
    ).fetchone()


def cancel(conn, owner, id) -> dict | None:
    with _transaction(conn):
        row = conn.execute(
            f"""UPDATE jobs SET state = 'cancelled', finished_at = statement_timestamp(),
                    updated_at = statement_timestamp()
                WHERE id = %s AND owner = %s AND state = 'queued' RETURNING {_PUBLIC}""",
            (id, owner),
        ).fetchone()
        if row is not None:
            return row
        if conn.execute("SELECT 1 FROM jobs WHERE id = %s AND owner = %s", (id, owner)).fetchone():
            raise Conflict("Only queued jobs can be cancelled")
        return None


def depth(conn) -> dict:
    # Separate aggregates keep both partial indexes available even when long
    # terminal history dwarfs the active queue. This is still one snapshot.
    return conn.execute(
        """SELECT
            count(*) FILTER (WHERE run_at <= statement_timestamp()) AS ready,
            count(*) FILTER (WHERE run_at > statement_timestamp()) AS delayed,
            (SELECT count(*) FROM jobs WHERE state = 'running') AS running,
            coalesce(extract(epoch FROM statement_timestamp() -
                min(greatest(run_at, created_at)) FILTER (
                    WHERE run_at <= statement_timestamp()
                )), 0)::float8 AS oldest_ready_seconds
        FROM jobs WHERE state = 'queued'"""
    ).fetchone()


def claim(conn, worker_id, lease_seconds) -> dict | None:
    _positive_lease(lease_seconds)
    token = uuid4()
    # Job transition and attempt insertion share one statement/snapshot.
    return conn.execute(
        f"""WITH candidate AS (
                SELECT id FROM jobs
                WHERE state = 'queued' AND run_at <= statement_timestamp()
                ORDER BY priority DESC, created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
            ), claimed AS (
                UPDATE jobs j SET state = 'running', worker_id = %s, lease_token = %s,
                    lease_expires_at = clock_timestamp() + %s * interval '1 second',
                    attempt_count = attempt_count + 1,
                    started_at = coalesce(started_at, statement_timestamp()),
                    updated_at = statement_timestamp()
                FROM candidate c WHERE j.id = c.id RETURNING j.*
            ), attempt AS (
                INSERT INTO job_attempts (job_id, attempt_no, token, worker_id, ready_at, started_at)
                SELECT id, attempt_count, lease_token, worker_id, greatest(run_at, created_at),
                    updated_at FROM claimed
            ) SELECT {_PUBLIC}, lease_token AS token, lease_expires_at, worker_id FROM claimed""",
        (worker_id, token, lease_seconds),
    ).fetchone()


def _positive_lease(lease_seconds) -> None:
    if not math.isfinite(lease_seconds) or lease_seconds <= 0:
        raise ValueError("lease_seconds must be finite and positive")


def _lock_attempt(conn, id, token):
    return conn.execute(
        """SELECT id, lease_token, attempt_count, max_retries, backoff_base, backoff_cap
           FROM jobs WHERE id = %s AND state = 'running' AND lease_token = %s FOR UPDATE""",
        (id, token),
    ).fetchone()


def renew(conn, id, token, lease_seconds) -> bool:
    _positive_lease(lease_seconds)
    with _transaction(conn):
        if _lock_attempt(conn, id, token) is None:
            return False
        # Wall clock AFTER obtaining the lock; even an unreaped expired lease
        # is no longer authority to extend or finish this attempt.
        return conn.execute(
            """UPDATE jobs SET lease_expires_at = clock_timestamp() + %s * interval '1 second'
               WHERE id = %s AND state = 'running' AND lease_token = %s
                 AND lease_expires_at > clock_timestamp()""",
            (lease_seconds, id, token),
        ).rowcount == 1


def retry_delay(attempt_count: int, base: float, cap: float, *, uniform=random.uniform) -> float:
    """Full jitter, first retry in [0, min(base, cap)]; injectable for deterministic tests."""
    try:
        ceiling = min(cap, math.ldexp(base, attempt_count - 1))
    except OverflowError:
        ceiling = cap
    return uniform(0, ceiling)


def _resolve(conn, job, outcome, result, error) -> bool:
    # Caller already holds the row lock. Only the reaper handles an expired
    # token; the complementary predicates make completion and recovery exclusive.
    expired = outcome == "lease_expired"
    if outcome == "success":
        state = "succeeded"
    elif outcome == "permanent":
        state = "failed"
    elif job["attempt_count"] <= job["max_retries"]:
        state = "queued"
    else:
        state = "dead_lettered"
    delay = (retry_delay(job["attempt_count"], job["backoff_base"], job["backoff_cap"])
             if state == "queued" else 0)
    message = None if outcome == "success" else str(error or outcome)
    comparator = "<=" if expired else ">"
    row = conn.execute(
        f"""WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS t)
            UPDATE jobs SET state = %(state)s,
                run_at = CASE WHEN %(state)s = 'queued'
                    THEN t + %(delay)s * interval '1 second' ELSE run_at END,
                finished_at = CASE WHEN %(state)s = 'queued' THEN NULL ELSE t END,
                result = %(result)s, last_error = coalesce(%(error)s::text, last_error),
                updated_at = t, worker_id = NULL, lease_token = NULL, lease_expires_at = NULL
            FROM instant WHERE id = %(id)s AND state = 'running' AND lease_token = %(token)s
              AND lease_expires_at {comparator} t
            RETURNING run_at, updated_at""",
        {"state": state, "delay": delay, "result": Jsonb(result) if outcome == "success" else None,
         "error": message, "id": job["id"], "token": job["lease_token"]},
    ).fetchone()
    if row is None:
        return False
    changed = conn.execute(
        """UPDATE job_attempts SET finished_at = %s, outcome = %s, error = %s, retry_at = %s
           WHERE job_id = %s AND attempt_no = %s AND token = %s AND outcome = 'running'""",
        (row["updated_at"], outcome, message, row["run_at"] if state == "queued" else None,
         job["id"], job["attempt_count"], job["lease_token"]),
    ).rowcount
    if changed != 1:
        raise RuntimeError("Running job has no matching open attempt")
    return True


def finish(conn, id, token, outcome, result=None, error=None) -> bool:
    if outcome not in ("success", "transient", "permanent", "timeout"):
        raise ValueError(f"Unknown attempt outcome: {outcome!r}")
    with _transaction(conn):
        job = _lock_attempt(conn, id, token)
        return job is not None and _resolve(conn, job, outcome, result, error)


def reap(conn, limit=100) -> int:
    if limit < 0:
        raise ValueError("limit must be nonnegative")
    with _transaction(conn):
        rows = conn.execute(
            """SELECT id, lease_token, attempt_count, max_retries, backoff_base, backoff_cap
               FROM jobs WHERE state = 'running' AND lease_expires_at <= statement_timestamp()
               ORDER BY lease_expires_at, id LIMIT %s FOR UPDATE SKIP LOCKED""", (limit,),
        ).fetchall()
        return sum(_resolve(conn, job, "lease_expired", None, "Worker lease expired") for job in rows)
