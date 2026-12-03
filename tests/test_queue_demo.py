import importlib.util
import json
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
from pathlib import Path
from uuid import UUID, uuid4


spec = importlib.util.spec_from_file_location("queue_demo", Path(__file__).parents[1] / "scripts/queue-demo.py")
demo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(demo)


def test_retry_reuses_body_and_idempotency_key(monkeypatch):
    calls = []
    job_id = str(uuid4())

    class Connection:
        def request(self, method, path, body, headers):
            calls.append((method, path, body, headers.copy()))

        def getresponse(self):
            self.status = 429 if len(calls) == 1 else 202
            return self

        def read(self):
            return json.dumps({"id": job_id}).encode()

        def getheader(self, name, default):
            return "1"

    monkeypatch.setenv("API_TOKEN", "test-caller")
    monkeypatch.setenv("ADMIN_TOKEN", "test-admin")
    monkeypatch.setattr(demo.http.client, "HTTPConnection", lambda *a, **k: Connection())
    monkeypatch.setattr(demo.time, "sleep", lambda delay: None)
    api = demo.API("http://127.0.0.1:8080")
    with ThreadPoolExecutor(max_workers=1) as pool:
        assert demo.submit(api, pool, StringIO(), "run", "single", 1) == [job_id]
    assert len(calls) == 2 and calls[0] == calls[1]
    assert calls[0][3]["Idempotency-Key"] == "run:single:1"
    assert calls[0][3]["Authorization"] == "Bearer test-caller"


def test_refresh_reads_every_saved_cohort_id_and_never_resubmits(tmp_path, monkeypatch):
    class ReadOnly:
        base = "http://127.0.0.1:8080"

        def call(self, path):
            job_id = str(UUID(path.removeprefix("/jobs/")))
            seen.append(job_id)
            return dict(id=job_id, state="succeeded", attempt_count=1, run_at=None, result={})

    api, seen, run = ReadOnly(), [], str(uuid4())
    rows = [{"group": name, "id": str(uuid4())} for name in ["single"] + ["batch50"] * 50 + ["delayed", "burst"]]
    with (tmp_path / (run + ".jsonl")).open("w") as file:
        for row in [{"origin": api.base}, *rows, {"group": "batch50", "not_confirmed": "HTTP 503"}]:
            file.write(json.dumps(row) + "\n")
    monkeypatch.setattr(demo, "RUNS", tmp_path)
    with ThreadPoolExecutor(max_workers=4) as pool:
        demo.refresh(api, pool, "latest")
    assert sorted(seen) == sorted(r["id"] for r in rows if r["group"] != "burst")
