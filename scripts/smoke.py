"""Verify auth, commit/execute/status and monitoring against a running API."""
import json
import os
import ssl
import time
import uuid
from urllib import error, request

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8080").rstrip("/")


class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None  # Never forward a bearer credential to a redirect target.


HTTP = request.build_opener(NoRedirect())


def call(path, token=None, data=None, key=None, *, method=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if key:
        headers["Idempotency-Key"] = key
    req = request.Request(BASE + path, headers=headers, method=method,
                          data=None if data is None else json.dumps(data).encode())
    try:
        with HTTP.open(req, timeout=5) as r:
            return r.status, r.read()
    except error.HTTPError as e:
        return e.code, e.read()


def main():
    client, admin = os.environ["API_TOKEN"], os.environ["ADMIN_TOKEN"]
    # App Platform may mark a rollout ACTIVE before the new public ingress is reachable.
    # Retry only unauthenticated readiness checks, never auth failures or job submissions.
    deadline = time.monotonic() + 90
    while True:
        try:
            code, _ = call("/health/ready")
            if code == 200:
                break
            if code not in (502, 503, 504):
                raise SystemExit(f"unexpected readiness status: {code}")
        except error.URLError as exc:
            if isinstance(exc.reason, ssl.SSLError):
                raise
        except (TimeoutError, ConnectionError):
            pass
        if time.monotonic() >= deadline:
            raise SystemExit("public ingress did not become ready within 90 seconds")
        time.sleep(2)
    for path in ("/health/live", "/health/ready"):
        assert call(path)[0] == 200, path
    code, raw = call("/openapi.json")
    assert code == 200
    schema = json.loads(raw)
    assert schema["paths"]["/jobs"]["post"]["security"] == [{"CallerToken": []}]
    assert schema["paths"]["/queue/depth"]["get"]["security"] == [{"OperatorToken": []}]
    for path in ("/metrics", "/queue/depth"):
        assert call(path)[0] in (401, 403), "missing admin auth: " + path
        assert call(path, client)[0] in (401, 403), "client has admin access: " + path
        assert call(path, admin)[0] == 200, path
    # Exercise the actual Swagger defaults, not separately maintained test payloads.
    def examples(path):
        return schema["paths"][path]["post"]["requestBody"]["content"]["application/json"]["examples"]

    jobs = examples("/jobs")
    assert next(iter(jobs)) == "echo", "the first demo should echo immediately"
    for example in jobs.values():
        check_job(client, example["value"])
    schedules = examples("/schedules")
    assert schedules, "no executable schedule example"
    for example in schedules.values():
        body = example["value"]
        code, raw = call("/schedules", client, body)
        assert code == 201, f"POST /schedules: HTTP {code}"
        scheduled = json.loads(raw)
        path = "/schedules/" + str(uuid.UUID(scheduled["id"]))
        try:
            assert scheduled["cron"] == body["cron"] and scheduled["next_run_at"]
        finally:
            assert call(path, client, method="DELETE")[0] == 204, "could not disable smoke schedule"
        print("Swagger schedule: created and disabled")


def check_job(client, body):
    code, response = call("/jobs", client, body)  # Just as Swagger sends it with the optional key blank.
    assert code == 202, f"POST /jobs: HTTP {code}"
    accepted = json.loads(response)
    path = "/jobs/" + str(uuid.UUID(accepted["id"]))
    assert accepted["status_url"].endswith(path)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        code, raw = call(path, client)
        assert code == 200, f"GET {path}: HTTP {code}"
        job = json.loads(raw)
        state = job.get("status", job.get("state"))
        if state == "succeeded":
            if body["handler"] == "echo":
                assert job["result"] == body["payload"]
            if body["handler"] == "sleep":
                assert job["result"] == {"slept": body["payload"]["seconds"]}
            print(f"Swagger {body['handler']}: succeeded; job_id={accepted['id']}")
            return
        assert state not in ("failed", "dead_lettered", "cancelled"), state
        time.sleep(0.25)
    raise SystemExit("accepted job did not succeed within 60 seconds")


if __name__ == "__main__":
    main()
