"""Supervise one real subprocess; no database handles cross the execution boundary."""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from typing import Callable, Optional

from . import handlers


class UnreapedChild(RuntimeError):
    """Escalate to a worker restart rather than exceeding the process bound."""


def execute(job: dict, lease_remaining: Callable[[], float]) -> Optional[dict]:
    """Return a finish() outcome, or None if ownership/shutdown precludes an ack."""
    deadline = time.monotonic() + job["timeout_seconds"]
    if lease_remaining() <= 0:
        return None
    request = json.dumps(
        {"id": str(job["id"]), "handler": job["handler"], "payload": job["payload"]},
        separators=(",", ":"), allow_nan=False,
    ).encode()
    reader, writer = os.pipe()
    try:
        # Skip site initialization for stdlib-only handlers. Running handlers.py
        # directly avoids importing FastAPI, the worker, or pool threads in children.
        cmd = [sys.executable] + (["-S"] if job["handler"] in handlers.STDLIB_HANDLERS else [])
        # Private, unlinked stdin: big payloads aren't exposed in argv and a
        # stopped child cannot wedge the worker while it is feeding a full pipe.
        with tempfile.TemporaryFile() as body:
            body.write(request)
            body.seek(0)
            proc = subprocess.Popen(
                cmd + [handlers.__file__, str(reader)],
                stdin=body, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                pass_fds=(reader,), start_new_session=True,
            )
    except BaseException:
        os.close(writer)
        raise
    finally:
        os.close(reader)

    try:
        while True:
            lease = lease_remaining()
            if lease <= 0:
                return None
            left = deadline - time.monotonic()
            if left <= 0:
                return {"outcome": "timeout", "error": "attempt timed out"}
            try:
                # communicate drains echo results even when larger than a pipe.
                output, _ = proc.communicate(timeout=min(left, lease, 0.1))
                break
            except subprocess.TimeoutExpired:
                continue
        if lease_remaining() <= 0:
            return None
        if proc.returncode != 0:
            return {"outcome": "transient", "error": f"handler process exited {proc.returncode}"}
        try:
            reply = json.loads(output)
            if reply["outcome"] not in {"success", "permanent", "transient"}:
                raise ValueError("invalid outcome")
            return reply
        except (ValueError, KeyError, TypeError):
            return {"outcome": "transient", "error": "invalid handler response"}
    finally:
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        os.close(writer)
        proc.stdout.close()
        try:
            proc.wait(timeout=1)
        except subprocess.TimeoutExpired as exc:
            raise UnreapedChild(f"SIGKILL did not reap pid {proc.pid}") from exc
