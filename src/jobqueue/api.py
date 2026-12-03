"""HTTP intake and inspection. No job handler executes in the web process."""
from __future__ import annotations

import hmac
import json
import logging
import os
import threading
from contextlib import asynccontextmanager
from typing import Annotated, Optional
from uuid import UUID

import psycopg
from fastapi import Body, Depends, FastAPI, Header, HTTPException, Path, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

from . import scheduler, store
from .admission import Admission, Overload
from .contracts import ECHO_DEMO, JOB_EXAMPLES, SCHEDULE_DEMO, SCHEDULE_EXAMPLES, JobSpec, ScheduleSpec
from .metrics import exposition

log = logging.getLogger(__name__)
JobId = Annotated[UUID, Path(description="Use the id returned by POST /jobs.")]
ScheduleId = Annotated[UUID, Path(description="Use the id returned by POST /schedules.")]
PUBLIC = ("id", "state", "handler", "priority", "attempt_count", "max_retries", "run_at",
          "created_at", "started_at", "finished_at", "last_error", "result", "schedule_id",
          "scheduled_for", "skipped_from")


class BoundedBody:
    """Reserve HTTP capacity for reads and cap chunked as well as fixed-length bodies."""
    def __init__(self, app):
        self.app = app
        self.slots = threading.BoundedSemaphore(int(os.getenv("HTTP_WRITE_SLOTS", "24")))

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["method"] != "POST" or scope["path"] not in ("/jobs", "/schedules"):
            return await self.app(scope, receive, send)
        if not self.slots.acquire(False):
            return await JSONResponse({"detail": "intake busy"}, 503, headers={"Retry-After": "1"})(scope, receive, send)
        try:
            data = bytearray()
            while True:
                msg = await receive()
                if msg["type"] == "http.disconnect":
                    return
                chunk = msg.get("body", b"")
                if len(data) + len(chunk) > 65536:
                    return await JSONResponse({"detail": "body exceeds 64 KiB"}, 413)(scope, receive, send)
                data.extend(chunk)
                if not msg.get("more_body"):
                    break
            delivered = False

            async def replay():
                nonlocal delivered
                if delivered:
                    return await receive()
                delivered = True
                return {"type": "http.request", "body": bytes(data), "more_body": False}

            await self.app(scope, replay, send)
        finally:
            self.slots.release()


def create_app():
    @asynccontextmanager
    async def lifespan(app):
        st = app.state
        st.admin = os.environ["ADMIN_TOKEN"]
        st.callers = json.loads(os.getenv("API_TOKENS_JSON", "{}"))
        if os.getenv("API_TOKEN"):
            st.callers["default"] = os.environ["API_TOKEN"]
        if (not st.admin or not st.callers or any(not isinstance(v, str) or not v for v in st.callers.values())
                or len(set([st.admin, *st.callers.values()])) != len(st.callers) + 1):
            raise ValueError("configure distinct, non-empty caller and admin tokens")
        dsn = os.environ["DATABASE_URL"]
        def pool(name, size):
            return ConnectionPool(dsn, min_size=1, max_size=size, timeout=1, name=name, open=True,
                                  kwargs={"row_factory": dict_row, "connect_timeout": 4,
                                          "options": "-c statement_timeout=5000 -c lock_timeout=1500"})
        st.writes = pool("submissions", int(os.getenv("API_WRITE_POOL", "8")))
        st.reads = pool("inspection", int(os.getenv("API_READ_POOL", "4")))
        st.gate = Admission(int(os.getenv("ADMISSION_LOW", "3000")), int(os.getenv("ADMISSION_HIGH", "6000")),
                            int(os.getenv("INTAKE_CONCURRENCY", "12")), float(os.getenv("CALLER_RATE", "150")),
                            int(os.getenv("CALLER_BURST", "200")))
        stop = threading.Event()
        def sample():
            try:
                with st.reads.connection() as conn:
                    depth = store.depth(conn)
                st.gate.observe(depth["ready"] + depth["delayed"])
            except (psycopg.Error, PoolTimeout):
                log.warning("admission_sample_unavailable")
        def loop():
            while not stop.wait(1):
                sample()
        sampler = threading.Thread(target=loop, name="admission-sampler", daemon=True)
        try:
            sample()
            sampler.start()
            yield
        finally:
            stop.set()
            if sampler.is_alive():
                sampler.join(timeout=7)
            st.writes.close()
            st.reads.close()

    app = FastAPI(title="Durable Job API", version="1", lifespan=lifespan, docs_url=None)
    app.add_middleware(BoundedBody)

    @app.get("/docs", include_in_schema=False)
    def docs():
        # A previously opened docs tab may still have the old schema and editable payload.
        # Reloading gets a fresh page and a distinct schema URL for this example revision.
        page = get_swagger_ui_html(title="Durable Job API - Swagger UI", openapi_url="/openapi.json?examples=2")
        page.headers["Cache-Control"] = "no-store"
        return page

    caller_auth = HTTPBearer(scheme_name="CallerToken", auto_error=False,
                             description="Jobs and schedules. Paste the caller token only, without 'Bearer '.")
    operator_auth = HTTPBearer(scheme_name="OperatorToken", auto_error=False,
                               description="Queue depth, dead letters and metrics. Paste the operator token only.")

    def bearer(credentials: Optional[HTTPAuthorizationCredentials]):
        if credentials is None:
            raise HTTPException(401, "bearer token required", headers={"WWW-Authenticate": "Bearer"})
        return credentials.credentials.encode()

    def caller(request: Request, credentials: Optional[HTTPAuthorizationCredentials] = Depends(caller_auth)):
        token = bearer(credentials)
        for owner, secret in request.app.state.callers.items():
            if hmac.compare_digest(token, secret.encode()):
                return owner
        raise HTTPException(403, "invalid caller token")

    def admin(request: Request, credentials: Optional[HTTPAuthorizationCredentials] = Depends(operator_auth)):
        if not hmac.compare_digest(bearer(credentials), request.app.state.admin.encode()):
            raise HTTPException(403, "operator token required")

    @app.exception_handler(store.Conflict)
    async def conflict(_, exc):
        return JSONResponse({"detail": str(exc)}, 409)

    @app.exception_handler(RequestValidationError)
    async def validation(request: Request, exc):
        body = {"detail": [{"loc": e["loc"], "msg": e["msg"]} for e in exc.errors()]}
        example = {"/jobs": ECHO_DEMO, "/schedules": SCHEDULE_DEMO}.get(request.url.path)
        if example and any(e["loc"][:1] == ("body",) for e in exc.errors()):
            body["example"] = example
        return JSONResponse(body, 422)

    @app.exception_handler(Overload)
    async def rejected(_, exc):
        return JSONResponse({"detail": exc.reason}, exc.status, headers={"Retry-After": "1"})

    @app.exception_handler(PoolTimeout)
    @app.exception_handler(psycopg.OperationalError)
    async def unavailable(_, exc):
        log.warning("database_unavailable type=%s", type(exc).__name__)
        return JSONResponse({"detail": "storage temporarily unavailable"}, 503, headers={"Retry-After": "1"})

    @app.get("/health/live")
    def live():
        return {"status": "live"}

    @app.get("/health/ready")
    def ready(request: Request):
        with request.app.state.reads.connection() as conn:
            conn.execute("SELECT id FROM jobs LIMIT 0")
        return {"status": "ready"}

    @app.post("/jobs", status_code=202)
    def submit(request: Request, response: Response,
               spec: Annotated[JobSpec, Body(openapi_examples=JOB_EXAMPLES)], owner=Depends(caller),
               key: Optional[str] = Header(
                   None, alias="Idempotency-Key", min_length=1, max_length=128,
                   description="Optional. Leave blank for a new job. Reuse a key only to replay the same request.")):
        st = request.app.state
        with st.gate.admit(owner), st.writes.connection() as conn:
            row = store.submit(conn, owner, spec.model_dump(mode="json"), key)
        url = f"/jobs/{row['id']}"
        response.headers["Location"] = url
        return {"id": row["id"], "status_url": url}

    @app.get("/jobs/{job_id}")
    def status(request: Request, job_id: JobId, owner=Depends(caller)):
        with request.app.state.reads.connection() as conn:
            row = store.get(conn, owner, job_id)
        if not row:
            raise HTTPException(404, "job not found")
        return {**{key: row.get(key) for key in PUBLIC}, "attempts": row["attempts"]}

    @app.post("/jobs/{job_id}/cancel")
    def cancel(request: Request, job_id: JobId, owner=Depends(caller)):
        with request.app.state.reads.connection() as conn:
            row = store.cancel(conn, owner, job_id)
        if not row:
            raise HTTPException(404, "job not found")
        return {"id": row["id"], "state": row["state"]}

    @app.post("/schedules", status_code=201)
    def schedule(request: Request, spec: Annotated[ScheduleSpec, Body(openapi_examples=SCHEDULE_EXAMPLES)],
                 owner=Depends(caller)):
        with request.app.state.gate.admit(owner), request.app.state.writes.connection() as conn:
            try:
                row = scheduler.create(conn, owner, spec.cron, spec.job.model_dump(mode="json"))
            except ValueError as exc:
                raise HTTPException(422, "invalid deterministic UTC cron expression") from exc
        return {"id": row["id"], "cron": spec.cron, "next_run_at": row["next_run_at"]}

    @app.delete("/schedules/{schedule_id}", status_code=204)
    def disable(request: Request, schedule_id: ScheduleId, owner=Depends(caller)):
        with request.app.state.reads.connection() as conn:
            found = scheduler.disable(conn, owner, schedule_id)
        if not found:
            raise HTTPException(404, "schedule not found")
        return Response(status_code=204)

    @app.get("/queue/depth", dependencies=[Depends(admin)])
    def depth(request: Request):
        with request.app.state.reads.connection() as conn:
            return store.depth(conn)

    @app.get("/queue/dead-letters", dependencies=[Depends(admin)])
    def dead_letters(request: Request, after_id: Optional[UUID] = None, limit: int = Query(50, ge=1, le=100)):
        with request.app.state.reads.connection() as conn:
            rows = conn.execute("""SELECT id, owner, handler, attempt_count, finished_at, last_error
                FROM jobs WHERE state='dead_lettered' AND (%s::uuid IS NULL OR id > %s)
                ORDER BY id LIMIT %s""", (after_id, after_id, limit + 1)).fetchall()
        return {"items": rows[:limit], "next_after_id": rows[limit - 1]["id"] if len(rows) > limit else None}

    @app.get("/metrics", dependencies=[Depends(admin)], response_class=PlainTextResponse)
    def metrics(request: Request):
        st = request.app.state
        with st.reads.connection() as conn:
            text = exposition(conn, st)
        return Response(text, media_type="text/plain; version=0.0.4")

    return app


app = create_app()
