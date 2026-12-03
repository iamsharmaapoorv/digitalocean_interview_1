"""Apply immutable, numbered SQL migrations: python -m jobqueue.migrate."""

from __future__ import annotations

import hashlib
import os
import re
from contextlib import nullcontext
from pathlib import Path

import psycopg
from psycopg.rows import dict_row


MIGRATIONS = Path(__file__).resolve().parents[2] / "migrations"
_LOCK = 0x4A514D4947524154  # "JQMIGRAT": independent of process/Python hash seed.


def migrate(conn: psycopg.Connection, directory: Path = MIGRATIONS) -> list[str]:
    files = {}
    for path in directory.glob("[0-9]*.sql"):
        version = int(re.match(r"\d+", path.name).group())
        if version in files:
            raise RuntimeError(f"Duplicate migration number {version}: {files[version].name}, {path.name}")
        files[version] = path
    if not files:
        raise RuntimeError(f"No migrations found in {directory}")
    applied = []
    transaction = conn.transaction() if conn.autocommit else nullcontext()
    with transaction, conn.cursor(row_factory=dict_row) as cur:
        # Acquire before even creating the tracking table: concurrent first boots
        # otherwise race in PostgreSQL's catalogs despite IF NOT EXISTS.
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (_LOCK,))
        cur.execute(
            """CREATE TABLE IF NOT EXISTS schema_migrations (
                version text PRIMARY KEY, checksum text NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
            )"""
        )
        cur.execute("SELECT version, checksum FROM schema_migrations")
        known = {row["version"]: row["checksum"] for row in cur.fetchall()}
        missing = known.keys() - {p.name for p in files.values()}
        if missing:
            raise RuntimeError(f"Missing applied migrations: {', '.join(sorted(missing))}")
        for version in sorted(files):
            path = files[version]
            data = path.read_bytes()
            checksum = hashlib.sha256(data).hexdigest()
            if path.name in known:
                if known[path.name] != checksum:
                    raise RuntimeError(f"Applied migration changed: {path.name}")
                continue
            cur.execute(data.decode("utf-8"), prepare=False)
            cur.execute(
                "INSERT INTO schema_migrations (version, checksum) VALUES (%s, %s)",
                (path.name, checksum),
            )
            applied.append(path.name)
    return applied


def main() -> None:
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise SystemExit("DATABASE_URL is required")
    with psycopg.connect(url, row_factory=dict_row) as conn:
        applied = migrate(conn)
    print("Applied: " + ", ".join(applied) if applied else "Schema is up to date.")


if __name__ == "__main__":
    main()
