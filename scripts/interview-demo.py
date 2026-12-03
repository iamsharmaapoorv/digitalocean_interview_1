"""Presenter-paced demo: three small jobs and a schedule that is immediately disabled."""
import argparse
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None  # never forward bearer tokens to an unexpected redirect target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pause", action="store_true", help="press Enter between talking points")
    args = parser.parse_args()
    base = os.getenv("BASE_URL", "http://127.0.0.1:8080").rstrip("/")
    url = urlparse(base)
    if url.scheme != "https" and not (url.scheme == "http" and url.hostname in ("localhost", "127.0.0.1", "::1")):
        raise SystemExit("use HTTPS outside loopback")
    caller, admin = os.environ["API_TOKEN"], os.environ["ADMIN_TOKEN"]
    key = "interview-" + uuid.uuid4().hex
    opener = build_opener(NoRedirect())

    def step(title):
        print("\n" + title, flush=True)
        if args.pause:
            input("Press Enter to demonstrate… ")

    def call(method, path, status, *, body=None, headers=None, operator=False):
        req = Request(base + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                      headers={"Authorization": "Bearer " + (admin if operator else caller),
                               "Content-Type": "application/json", **(headers or {})})
        try:
            res = opener.open(req, timeout=7)
        except HTTPError as exc:
            res = exc
        with res:
            if res.status != status:
                raise SystemExit(f"{method} {path}: expected {status}, got {res.status}")
            return None if res.status == 204 else json.load(res)

    def terminal(path, expected):
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            row = call("GET", path, 200)
            if row["state"] not in ("queued", "running"):
                if row["state"] != expected:
                    raise SystemExit(f"{path}: expected {expected}, got {row['state']}")
                print(json.dumps({k: row[k] for k in ("id", "state", "attempt_count", "last_error", "result")}))
                return row
            time.sleep(0.15)
        raise SystemExit(f"{path} still pending. Inspect worker readiness and queue depth; do not resubmit.")

    step("1. A commit acknowledges work; a retry of the request is not a new job.")
    body = {"handler": "echo", "payload": {"message": "interview"}}
    headers = {"Idempotency-Key": key}
    first = call("POST", "/jobs", 202, body=body, headers=headers)
    print("202:", first)
    if call("POST", "/jobs", 202, body=body, headers=headers) != first:
        raise SystemExit("replay did not return the same job")
    call("POST", "/jobs", 409, body={**body, "priority": 2}, headers=headers)
    print("Replay: same ID. Changed priority with the same key: 409.")
    terminal(first["status_url"], "succeeded")

    step("2. A delayed job is durable and visible, but not eligible to be claimed.")
    later = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    queued = call("POST", "/jobs", 202, body={**body, "run_at": later})
    print("Depth before cancelling:", call("GET", "/queue/depth", 200, operator=True))
    print("Pending-only cancel:", call("POST", queued["status_url"] + "/cancel", 200))
    terminal(queued["status_url"], "cancelled")

    step("3. One retry means two claims. Show the terminal record and attempt history.")
    job = call("POST", "/jobs", 202, body={"handler": "fail", "max_retries": 1,
               "backoff_base": 0.1, "backoff_cap": 0.1, "payload": {"permanent": False}})
    row = terminal(job["status_url"], "dead_lettered")
    outcomes = [a["outcome"] for a in row["attempts"]]
    if outcomes != ["transient", "transient"]:
        raise SystemExit(f"unexpected attempt history: {outcomes}")
    print("Attempt outcomes:", outcomes)
    print("This intentional dead letter may trigger the demo environment's alert.")

    step("4. Schedule a job every five minutes; then stop the schedule.")
    spec = call("GET", "/openapi.json", 200)
    examples = spec["paths"]["/schedules"]["post"]["requestBody"]["content"]["application/json"]["examples"]
    body = next(iter(examples.values()))["value"]
    schedule = call("POST", "/schedules", 201, body=body)
    schedule_id = uuid.UUID(schedule["id"])
    try:
        print("201: schedule saved; next_run_at:", schedule["next_run_at"])
    finally:
        call("DELETE", f"/schedules/{schedule_id}", 204)
        print("204: demo schedule disabled.")


if __name__ == "__main__":
    main()
