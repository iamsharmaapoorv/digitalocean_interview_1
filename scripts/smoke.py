"""Verify auth, commit/execute/status and monitoring against a running API."""
import json
import os
import time
import uuid
from urllib import error, request

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8080").rstrip("/")


class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None  # Never forward a bearer credential to a redirect target.


HTTP = request.build_opener(NoRedirect())


def call(path, token=None, data=None, key=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if key:
        headers["Idempotency-Key"] = key
    req = request.Request(BASE + path, headers=headers,
                          data=None if data is None else json.dumps(data).encode())
    try:
        with HTTP.open(req, timeout=5) as r:
            return r.status, r.read()
    except error.HTTPError as e:
        return e.code, e.read()


def main():
    client, admin = os.environ["API_TOKEN"], os.environ["ADMIN_TOKEN"]
    for path in ("/health/live", "/health/ready"):
        assert call(path)[0] == 200, path
    for path in ("/metrics", "/queue/depth"):
        assert call(path)[0] in (401, 403), "missing admin auth: " + path
        assert call(path, client)[0] in (401, 403), "client has admin access: " + path
        assert call(path, admin)[0] == 200, path
    body = {"handler": "sleep", "payload": {"seconds": 0.25, "pad": "x" * 1000}}
    key = str(uuid.uuid4())
    code, response = call("/jobs", client, body, key)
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
            print(f"smoke passed; job_id={accepted['id']}")
            return
        assert state not in ("failed", "dead_lettered", "cancelled"), state
        time.sleep(0.25)
    raise SystemExit("accepted job did not succeed within 60 seconds")


if __name__ == "__main__":
    main()
