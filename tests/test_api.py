import os
import subprocess
import sys
import time

from fastapi.testclient import TestClient

from jobqueue.api import create_app
from jobqueue.handlers import HANDLER_NAMES

CALLER = {"Authorization": "Bearer test-caller"}
ADMIN = {"Authorization": "Bearer test-operator"}


def test_swagger_authorization_matches_each_route():
    schema = create_app().openapi()
    schemes = schema["components"]["securitySchemes"]
    assert set(schemes) == {"CallerToken", "OperatorToken"}
    assert all(s["type"] == "http" and s["scheme"] == "bearer" for s in schemes.values())
    for path, methods in schema["paths"].items():
        for operation in methods.values():
            if path.startswith("/health/"):
                assert not operation.get("security")
            else:
                role = "OperatorToken" if path.startswith(("/queue/", "/metrics")) else "CallerToken"
                assert operation["security"] == [{role: []}]
            assert all(p["name"].lower() != "authorization" for p in operation.get("parameters", []))


def test_swagger_examples_are_submittable_verbatim(db):
    with TestClient(create_app()) as api:
        schema = api.get("/openapi.json").json()
        handler = schema["components"]["schemas"]["JobSpec"]["properties"]["handler"]
        assert set(handler["enum"]) == HANDLER_NAMES
        bodies = {path: operation["requestBody"]["content"]["application/json"]["examples"]
                  for path, methods in schema["paths"].items() for operation in methods.values()
                  if "requestBody" in operation}
        assert set(bodies) == {"/jobs", "/schedules"}
        first = next(iter(bodies["/jobs"].values()))["value"]
        assert first["handler"] == "echo" and first["payload"]["message"] and "run_at" not in first
        for path, examples in bodies.items():
            assert examples
            for example in examples.values():
                result = api.post(path, headers=CALLER, json=example["value"])
                if path == "/jobs":
                    assert result.status_code == 202, result.text
                    assert api.get(result.json()["status_url"], headers=CALLER).json()["state"] == "queued"
                else:
                    assert result.status_code == 201, result.text
                    assert api.delete(f"/schedules/{result.json()['id']}", headers=CALLER).status_code == 204


def test_stale_schedule_placeholder_offers_a_complete_working_replacement(db):
    with TestClient(create_app()) as api:
        docs = api.get("/docs")
        assert docs.headers["cache-control"] == "no-store"
        assert "/openapi.json?examples=2" in docs.text
        bad = api.post("/schedules", headers=CALLER, json={"cron": "string", "job": {"handler": "string"}})
        assert bad.status_code == 422
        assert {tuple(e["loc"]) for e in bad.json()["detail"]} == {("body", "cron"), ("body", "job", "handler")}
        example = bad.json()["example"]
        schema = api.get("/openapi.json").json()["components"]["schemas"]["ScheduleSpec"]
        assert schema["example"] == example == schema["examples"][0]
        saved = api.post("/schedules", headers=CALLER, json=example)
        assert saved.status_code == 201
        assert api.delete(f"/schedules/{saved.json()['id']}", headers=CALLER).status_code == 204


def test_submission_survives_api_restart_then_separate_worker_runs(db):
    with TestClient(create_app()) as api:
        body = {"handler": "echo", "payload": {"message": "durable"}}
        headers = {**CALLER, "Idempotency-Key": "logical-job"}
        response = api.post("/jobs", json=body, headers=headers)
        assert response.status_code == 202, response.text
        location = response.headers["Location"]
        assert api.post("/jobs", json=body, headers=headers).json() == response.json()
        assert api.post("/jobs", json={**body, "priority": 2}, headers=headers).status_code == 409
        assert api.get(location, headers=CALLER).json()["state"] == "queued"
    with TestClient(create_app()) as api:
        worker = subprocess.Popen([sys.executable, "-m", "jobqueue.worker"],
                                  env={**os.environ, "WORKER_SLOTS": "1", "POLL_SECONDS": "0.05"})
        try:
            end = time.monotonic() + 15
            while time.monotonic() < end:
                status = api.get(location, headers=CALLER).json()
                if status["state"] == "succeeded":
                    break
                assert worker.poll() is None
                time.sleep(0.05)
            assert status["state"] == "succeeded", status
            assert status["result"] == body["payload"]
            assert [a["outcome"] for a in status["attempts"]] == ["success"]
            metrics = api.get("/metrics", headers=ADMIN)
            assert metrics.status_code == 200 and 'jobqueue_latency_seconds{quantile="0.95"}' in metrics.text
        finally:
            worker.terminate()
            try:
                worker.wait(timeout=8)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait()


def test_controls_and_authentication(db, monkeypatch):
    monkeypatch.setenv("API_TOKENS_JSON", '{"other":"test-other"}')
    with TestClient(create_app()) as api:
        assert api.get("/health/ready").is_success
        assert api.get("/queue/depth").status_code == 401
        assert api.get("/queue/depth", headers=CALLER).status_code == 403
        assert api.post("/jobs", json={"handler": "echo"}, headers=ADMIN).status_code == 403
        basic = api.get("/queue/depth", headers={"Authorization": "Basic wrong-scheme"})
        assert basic.status_code == 401 and basic.headers["WWW-Authenticate"] == "Bearer"
        body = {"handler": "echo", "run_at": "2099-01-01T10:00:00Z"}
        location = api.post("/jobs", json=body, headers=CALLER).json()["status_url"]
        assert api.get("/queue/depth", headers=ADMIN).json()["delayed"] == 1
        assert api.get(location, headers={"Authorization": "Bearer test-other"}).status_code == 404
        assert api.post(location + "/cancel", headers=CALLER).json()["state"] == "cancelled"
        schedule = {"cron": "* * * * *", "job": {"handler": "echo"}}
        res = api.post("/schedules", json=schedule, headers=CALLER)
        assert res.status_code == 201, res.text
        assert api.delete("/schedules/" + res.json()["id"], headers=CALLER).status_code == 204
        for invalid in [{"handler": "undeclared"}, {**body, "run_at": "2099-01-01T10:00:00"},
                        {"handler": "echo", "backoff_base": 3, "backoff_cap": 1}]:
            assert api.post("/jobs", json=invalid, headers=CALLER).status_code == 422
        assert api.post("/schedules", json={**schedule, "cron": "never"}, headers=CALLER).status_code == 422
        assert api.post("/jobs", json={"handler": "echo", "payload": {"x": "a" * 70000}},
                        headers=CALLER).status_code == 413


def test_overload_sheds_only_new_work_and_reopens(db, monkeypatch):
    monkeypatch.setenv("ADMISSION_HIGH", "2")
    monkeypatch.setenv("ADMISSION_LOW", "0")
    with TestClient(create_app()) as api:
        job = {"handler": "echo"}
        accepted = [api.post("/jobs", headers=CALLER, json=job).json()["status_url"] for _ in range(2)]
        api.app.state.gate.observe(2)
        rejected = api.post("/jobs", headers=CALLER, json=job)
        assert rejected.status_code == 503 and rejected.headers["Retry-After"]
        for url in accepted:
            assert api.get(url, headers=CALLER).json()["state"] == "queued"
            assert api.post(url + "/cancel", headers=CALLER).is_success
        api.app.state.gate.observe(0)
        assert api.post("/jobs", headers=CALLER, json=job).status_code == 202
