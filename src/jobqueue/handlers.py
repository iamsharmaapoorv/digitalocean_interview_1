"""Allowlisted handlers and their private, one-attempt subprocess entry point."""
from __future__ import annotations

import json
import math
import os
import signal
import sys
import time


class PermanentError(Exception):
    """Retrying these inputs will not help."""


class TransientError(Exception):
    """A later attempt may succeed."""


def _seconds(payload, key, default=0):
    value = payload.get(key, default)
    if type(value) not in (int, float) or not 0 <= value <= 86400 or not math.isfinite(value):
        raise PermanentError(f"{key} must be a number between 0 and 86400")
    return value


def echo(job_id, payload):
    return payload


def sleep(job_id, payload):
    seconds = _seconds(payload, "seconds")
    time.sleep(seconds)
    return {"slept": seconds}


def fail(job_id, payload):
    permanent = payload.get("permanent", False)
    if not isinstance(permanent, bool):
        raise PermanentError("permanent must be a boolean")
    if permanent:
        raise PermanentError("permanent handler failure")
    raise TransientError("transient handler failure")


def effect(job_id, payload):
    # Import the database driver only in handlers that need it. Autocommit and
    # the stable job ID make this effect durable and deduplicated across claims.
    import psycopg

    pause = _seconds(payload, "pause_after")
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        inserted = conn.execute(
            "INSERT INTO demo_effects(job_id) VALUES (%s) ON CONFLICT (job_id) DO NOTHING",
            (job_id,),
        ).rowcount == 1
    if inserted:
        time.sleep(pause)  # Testable commit-before-ack gap, without holding a connection.
    return {"job_id": job_id}


_HANDLERS = {"echo": echo, "sleep": sleep, "fail": fail, "effect": effect}
HANDLER_NAMES = frozenset(_HANDLERS)
STDLIB_HANDLERS = frozenset(("echo", "sleep", "fail"))


def _watch_parent(fd):
    # The worker is the sole writer. SIGKILL closes its descriptors even when
    # signal handlers never run. This also works on macOS, without Linux prctl.
    os.read(fd, 1)
    os.killpg(0, signal.SIGKILL)


def _main():
    import _thread

    _thread.start_new_thread(_watch_parent, (int(sys.argv[1]),))
    job = json.load(sys.stdin)
    try:
        handler = _HANDLERS.get(job["handler"])
        if handler is None:
            raise PermanentError("unknown handler")
        result = handler(job["id"], job["payload"])
        reply = {"outcome": "success", "result": result}
    except PermanentError as exc:
        reply = {"outcome": "permanent", "error": str(exc)}
    except TransientError as exc:
        reply = {"outcome": "transient", "error": str(exc)}
    except Exception as exc:
        # Do not persist payloads, database diagnostics or credentials in job status.
        reply = {"outcome": "transient", "error": f"handler raised {type(exc).__name__}"}
    json.dump(reply, sys.stdout, separators=(",", ":"), allow_nan=False)


if __name__ == "__main__":
    _main()
    # This one-shot process has a deliberately blocked guardian thread. Avoid
    # racing interpreter finalization against its startup for very fast jobs.
    sys.stdout.flush()
    os._exit(0)
