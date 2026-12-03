"""Coalescing UTC cron scheduler. Multiple workers can safely run tick()."""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from croniter import croniter
from psycopg.types.json import Jsonb

from . import store


_BATCH = 64


def _cron(expression: str, anchor: datetime):
    # A fresh iterator must always describe the same calendar. R (random)
    # and H (hashed) aren't conventional deterministic five-field schedules.
    if len(expression.split()) != 5 or re.search(r"(?<![a-z])[rh](?![a-z])", expression, re.I):
        raise ValueError("Expected a deterministic five-field UTC cron expression")
    return croniter(expression, anchor.astimezone(timezone.utc), ret_type=datetime)


def create(conn, owner, cron, spec) -> dict:
    expression = " ".join(cron.split())
    with store._transaction(conn):
        now = conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]
        next_run = _cron(expression, now).get_next()
        return conn.execute(
            """INSERT INTO schedules (id, owner, cron, spec, next_run_at)
               VALUES (%s, %s, %s, %s, %s) RETURNING *""",
            (uuid4(), owner, expression, Jsonb(spec), next_run),
        ).fetchone()


def disable(conn, owner, id) -> bool:
    return conn.execute(
        """UPDATE schedules SET enabled = false,
               disabled_at = coalesce(disabled_at, statement_timestamp())
           WHERE id = %s AND owner = %s""", (id, owner),
    ).rowcount == 1


def tick(conn) -> int:
    """Insert at most one (most recent) due occurrence per selected schedule.

    Both the occurrence and the cursor advance commit together. Skipped slots
    are recorded as an exact half-open range on the occurrence, not counted
    by walking elapsed minutes. Both work and writes are bounded per tick.
    """
    count = 0
    with store._transaction(conn):
        due = conn.execute(
            """SELECT id, owner, cron, spec, next_run_at, statement_timestamp() AS as_of
               FROM schedules WHERE enabled AND next_run_at <= statement_timestamp()
               ORDER BY next_run_at, id LIMIT %s FOR UPDATE SKIP LOCKED""", (_BATCH,),
        ).fetchall()
        for schedule in due:
            now = schedule["as_of"].astimezone(timezone.utc)
            # get_prev is strictly exclusive; using the next minute includes
            # an occurrence exactly on the current minute's boundary.
            next_minute = now.replace(second=0, microsecond=0) + timedelta(minutes=1)
            slot = _cron(schedule["cron"], next_minute).get_prev()
            next_slot = _cron(schedule["cron"], now).get_next()
            first = schedule["next_run_at"]
            skipped_from = first if first < slot else None
            row = store._insert(
                conn, store._spec_values(schedule["owner"], schedule["spec"]),
                schedule_id=schedule["id"], scheduled_for=slot, skipped_from=skipped_from,
            )
            count += int(row is not None)
            conn.execute(
                """UPDATE schedules SET next_run_at = %s, last_scheduled_for = %s,
                       last_skipped_from = %s WHERE id = %s""",
                (next_slot, slot, skipped_from, schedule["id"]),
            )
    return count
