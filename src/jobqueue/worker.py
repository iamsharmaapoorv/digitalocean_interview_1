"""Run with python -m jobqueue.worker. One slot claims at most one job at a time."""
from __future__ import annotations

import json
import logging
import math
import os
import signal
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from socket import gethostname
from uuid import uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from . import runner, scheduler, store

LOG = logging.getLogger("jobqueue.worker")


@dataclass(frozen=True)
class Settings:
    database_url: str
    slots: int
    lease: float
    poll: float
    grace: float
    health_port: int | None

    @classmethod
    def from_env(cls):
        opts = cls(
            os.environ["DATABASE_URL"], int(os.getenv("WORKER_SLOTS", "4")),
            float(os.getenv("LEASE_SECONDS", "30")), float(os.getenv("POLL_SECONDS", "0.25")),
            float(os.getenv("WORKER_SHUTDOWN_SECONDS", "5")),
            int(os.environ["HEALTH_PORT"]) if os.getenv("HEALTH_PORT") else None,
        )
        if not (1 <= opts.slots <= 128 and all(
            math.isfinite(v) and v > 0 for v in (opts.lease, opts.poll)
        ) and 0 <= opts.grace <= 120):
            raise ValueError("invalid worker concurrency, lease, poll interval or shutdown grace")
        return opts


@dataclass
class Attempt:
    id: object
    token: object
    expires: float  # Conservative monotonic deadline; PostgreSQL is authoritative.


class Worker:
    def __init__(self, settings: Settings):
        self.cfg = settings
        self.id = f"{gethostname()}:{os.getpid()}:{uuid4()}"
        self.pool = ConnectionPool(
            settings.database_url, min_size=0,
            max_size=min(settings.slots + 2, int(os.getenv("WORKER_DB_POOL", "8"))),
            timeout=2, open=True, name="worker",
            kwargs={"row_factory": dict_row, "connect_timeout": 3,
                    "options": "-c statement_timeout=3000 -c lock_timeout=1500"},
        )
        self.lock = threading.Lock()
        self.active: dict[object, Attempt] = {}
        self.circuit_until = 0.0
        self.last_heartbeat = float("-inf")
        self.stop_claims = threading.Event()
        self.force_stop = threading.Event()
        self.signal_received = False

    def request_shutdown(self, *_):
        # A Python signal handler can interrupt Event.wait while its lock is
        # held by the main thread. Only assign a flag here; wake threads in run().
        self.signal_received = True

    def _db_error(self, operation, exc):
        # A pool/DB outage must not turn every empty slot into a hot retry loop.
        with self.lock:
            now = time.monotonic()
            should_log = self.circuit_until <= now
            self.circuit_until = now + 1
            self.last_heartbeat = float("-inf")
        if should_log:
            LOG.warning("%s: %s; pausing database polling", operation, type(exc).__name__)

    def _wait_circuit(self, stop):
        with self.lock:
            delay = self.circuit_until - time.monotonic()
        return stop.wait(max(0, delay))

    def _lease_remaining(self, attempt):
        if self.force_stop.is_set():
            return 0
        with self.lock:
            return attempt.expires - time.monotonic()

    def _run_attempt(self, job, attempt):
        with self.lock:
            self.active[attempt.token] = attempt
        try:
            try:
                reply = runner.execute(job, lambda: self._lease_remaining(attempt))
            except runner.UnreapedChild:
                raise  # Never free a slot for another process while its child still exists.
            except Exception:
                LOG.exception("cannot run handler for job %s", attempt.id)
                reply = {"outcome": "transient", "error": "handler execution unavailable"}
            if reply is not None and self._lease_remaining(attempt) > 0:
                with self.pool.connection() as conn:
                    accepted = store.finish(conn, attempt.id, attempt.token, **reply)
                if not accepted:
                    LOG.info("discarded fenced completion for job %s", attempt.id)
        finally:
            with self.lock:
                del self.active[attempt.token]

    def _slot(self):
        while not self.stop_claims.is_set():
            if self._wait_circuit(self.stop_claims):
                break
            try:
                with self.pool.connection() as conn:
                    if self.signal_received or self.stop_claims.is_set():
                        return
                    start = time.monotonic()
                    job = store.claim(conn, self.id, self.cfg.lease)
                if job:
                    self._run_attempt(job, Attempt(job["id"], job["token"], start + self.cfg.lease))
                else:
                    self.stop_claims.wait(self.cfg.poll)
            except psycopg.Error as exc:
                self._db_error("claim/finish", exc)

    def _renew(self):
        while not self.force_stop.wait(min(1, self.cfg.lease / 4)):
            with self.lock:
                due = [a for a in self.active.values()
                       if 0 < a.expires <= time.monotonic() + self.cfg.lease / 2]
            for attempt in due:
                if self.force_stop.is_set():
                    return
                try:
                    with self.pool.connection() as conn:
                        start = time.monotonic()
                        ok = store.renew(conn, attempt.id, attempt.token, self.cfg.lease)
                    expires = start + self.cfg.lease if ok else 0
                except psycopg.Error as exc:
                    self._db_error("lease renewal", exc)
                    expires = 0  # Ownership is uncertain; stop the child, do not ack.
                with self.lock:
                    attempt.expires = expires

    def _maintain(self):
        try:
            while not self.force_stop.is_set():
                if self._wait_circuit(self.force_stop):
                    break
                try:
                    with self.pool.connection() as conn:
                        store.reap(conn)
                    with self.pool.connection() as conn:
                        scheduler.tick(conn)
                    with self.lock:
                        busy = len(self.active)
                    with self.pool.connection() as conn:
                        conn.execute(
                            """INSERT INTO worker_heartbeats(worker_id,slots,busy,seen_at)
                               VALUES (%s,%s,%s,clock_timestamp()) ON CONFLICT(worker_id)
                               DO UPDATE SET slots=excluded.slots, busy=excluded.busy,
                                             seen_at=excluded.seen_at""",
                            (self.id, self.cfg.slots, busy),
                        )
                    with self.lock:
                        self.last_heartbeat = time.monotonic()
                except psycopg.Error as exc:
                    self._db_error("housekeeping", exc)
                self.force_stop.wait(min(1, max(0.1, self.cfg.lease / 3)))
        finally:
            try:
                with self.pool.connection() as conn:
                    conn.execute("DELETE FROM worker_heartbeats WHERE worker_id=%s", (self.id,))
            except psycopg.Error:
                pass  # Readers exclude stale heartbeats, including for SIGKILL.

    def _health_server(self):
        worker = self

        class HealthHandler(BaseHTTPRequestHandler):
            timeout = 1

            def do_GET(self):
                if self.path not in ("/health/live", "/health/ready"):
                    self.send_error(404)
                    return
                with worker.lock:
                    ready = (not worker.stop_claims.is_set() and
                             time.monotonic() - worker.last_heartbeat < 5)
                    busy = len(worker.active)
                data = json.dumps({"ready": ready, "slots": worker.cfg.slots, "busy": busy}).encode()
                self.send_response(200 if ready or self.path == "/health/live" else 503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, fmt, *args):
                pass

        server = HTTPServer(("", self.cfg.health_port), HealthHandler)
        server.timeout = 0.25
        return server

    def run(self):
        server = self._health_server() if self.cfg.health_port is not None else None

        def health():
            while not self.force_stop.is_set():
                server.handle_request()

        def spawn(name, target):
            # If a supervising loop itself breaks, fail the process so its
            # orchestrator can restart it. Never silently lose one slot forever.
            def guarded():
                try:
                    target()
                except Exception:
                    LOG.exception("%s stopped unexpectedly", name)
                    self.force_stop.set()
                    self.stop_claims.set()
            thread = threading.Thread(target=guarded, name=name, daemon=True)
            thread.start()
            return thread

        controls = [spawn("leases", self._renew), spawn("housekeeping", self._maintain)]
        if server:
            controls.append(spawn("health", health))
        slots = [spawn(f"slot-{i}", self._slot) for i in range(self.cfg.slots)]
        LOG.info("worker %s started with %d slots", self.id, self.cfg.slots)
        while not self.signal_received and not self.stop_claims.wait(0.1):
            pass
        self.stop_claims.set()
        failed = self.force_stop.is_set()
        deadline = time.monotonic() + (0 if failed else self.cfg.grace)
        for thread in slots:
            thread.join(max(0, deadline - time.monotonic()))
        # Interrupted attempts keep their lease; the recovery loop records them.
        # Daemon DB threads cannot hold process exit hostage to a severed network.
        self.force_stop.set()
        deadline = time.monotonic() + 2
        for thread in slots + controls:
            thread.join(max(0, deadline - time.monotonic()))
        if server:
            server.server_close()
        self.pool.close(timeout=0.25)
        if failed:
            raise RuntimeError("worker supervision failed")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    worker = Worker(Settings.from_env())
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, worker.request_shutdown)
    worker.run()


if __name__ == "__main__":
    main()
