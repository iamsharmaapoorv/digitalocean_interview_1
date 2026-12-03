import os
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from jobqueue.migrate import migrate


@pytest.fixture(scope="session")
def isolated_database():
    # Never truncate the database supplied by the caller. The test role needs CREATEDB.
    base = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    if not base:
        pytest.fail("Set TEST_DATABASE_URL to a disposable PostgreSQL instance; integration tests are not skipped.")
    name = "queue_test_" + uuid4().hex
    with psycopg.connect(base, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            dsn = make_conninfo(base, dbname=name)
            with psycopg.connect(dsn) as conn:
                migrate(conn)
            yield dsn
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture
def db(isolated_database, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", isolated_database)
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1] / "src"))
    monkeypatch.setenv("API_TOKEN", "test-caller")
    monkeypatch.setenv("ADMIN_TOKEN", "test-operator")
    with psycopg.connect(isolated_database, autocommit=True, row_factory=dict_row) as conn:
        conn.execute("TRUNCATE job_attempts, demo_effects, jobs, schedules, worker_heartbeats")
        yield conn
