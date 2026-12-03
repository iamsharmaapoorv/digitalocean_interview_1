from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from jobqueue import handlers, runner


def job(handler, payload, timeout=5):
    return {"id": uuid4(), "handler": handler, "payload": payload, "timeout_seconds": timeout}


def test_large_echo_and_allowlist():
    payload = {"value": "a" * 32700}
    assert runner.execute(job("echo", payload), lambda: 5) == {
        "outcome": "success", "result": payload,
    }
    assert handlers.HANDLER_NAMES == {"echo", "sleep", "fail", "effect"}
    for handler, payload in (("not_registered", {}), ("sleep", {"seconds": -1}),
                             ("fail", {"permanent": "false"})):
        assert runner.execute(job(handler, payload), lambda: 5)["outcome"] == "permanent"


def test_fast_concurrent_children_exit_cleanly():
    def run(i):
        return runner.execute(job("echo", {"i": i}), lambda: 5)

    with ThreadPoolExecutor(max_workers=4) as slots:
        replies = list(slots.map(run, range(24)))
    assert replies == [{"outcome": "success", "result": {"i": i}} for i in range(24)]


@pytest.mark.parametrize("lose_lease", [False, True])
def test_abort_kills_and_reaps_the_actual_process(monkeypatch, lose_lease):
    processes = []
    popen = subprocess.Popen

    def observe(*args, **kwargs):
        processes.append(popen(*args, **kwargs))
        return processes[-1]

    monkeypatch.setattr(runner.subprocess, "Popen", observe)
    start = time.monotonic()
    lease = (lambda: start + 0.3 - time.monotonic()) if lose_lease else (lambda: 30)
    reply = runner.execute(job("sleep", {"seconds": 20}, timeout=5 if lose_lease else 0.3), lease)
    if lose_lease:
        assert reply is None  # The worker must not finish a job it no longer owns.
    else:
        assert reply["outcome"] == "timeout"
    assert processes[0].returncode == -signal.SIGKILL
    assert time.monotonic() - start < 4


def test_worker_death_pipe_terminates_orphan():
    # Keep stdin open so json.load cannot complete. Dropping the sole writer
    # simulates the descriptor closure performed by the kernel on worker SIGKILL.
    reader, writer = os.pipe()
    try:
        child = subprocess.Popen(
            [sys.executable, "-S", handlers.__file__, str(reader)],
            pass_fds=(reader,), stdin=subprocess.PIPE, start_new_session=True,
        )
    finally:
        os.close(reader)
        os.close(writer)
    try:
        assert child.wait(timeout=4) == -signal.SIGKILL
    finally:
        child.kill()
        child.stdin.close()
        child.wait(timeout=2)
