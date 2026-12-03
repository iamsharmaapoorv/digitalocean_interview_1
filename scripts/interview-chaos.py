"""Rehearse real process/DB failures in a fresh LOCAL Compose project, never a cloud app."""
import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]


def wait(label, check, seconds=55):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            value = check()
            if value:
                return value
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(0.2)
    raise SystemExit(f"Timed out: {label}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--pause", action="store_true", help="wait for Enter before injecting each fault")
    args = p.parse_args()
    if not shutil.which("docker"):
        p.error("Docker with local Compose required")
    endpoint = os.getenv("DOCKER_HOST") or subprocess.check_output(
        ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"], text=True).strip()
    if not endpoint.startswith("unix://"):
        p.error("refusing a non-local Docker endpoint")
    project = "queue-chaos-" + uuid.uuid4().hex[:12]
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = {**os.environ, "API_PORT": str(port), "WORKER_SLOTS": "1", "LEASE_SECONDS": "3",
           "QUEUE_IMAGE": project + ":local", "ADMISSION_HIGH": "100", "ADMISSION_LOW": "25"}
    compose = ["docker", "compose", "--env-file", "/dev/null", "-f", str(ROOT / "compose.yaml"), "-p", project]

    def command(cmd, capture=False, **kw):
        return subprocess.run(cmd, check=True, env=env, cwd=ROOT, text=True,
                              stdout=subprocess.PIPE if capture else None, **kw)

    def sql(query):
        return command(compose + ["exec", "-T", "db", "psql", "-XAt", "-U", "queue", "-d", "queue",
                                  "-c", query], True).stdout.strip()

    def http(method, path, body=None, key=None):
        req = Request(f"http://127.0.0.1:{port}" + path, method=method,
                      data=json.dumps(body).encode() if body is not None else None,
                      headers={"Content-Type": "application/json", "Authorization": "Bearer local-api-only",
                               **({"Idempotency-Key": key} if key else {})})
        try:
            response = urlopen(req, timeout=6)
        except HTTPError as exc:
            response = exc
        with response:
            return response.status, json.load(response)

    def accept(body, key):
        code, result = http("POST", "/jobs", body, key)
        if code != 202:
            raise RuntimeError(f"expected 202; got {code}: {result}")
        return str(uuid.UUID(result["id"]))

    def status(job):
        return http("GET", "/jobs/" + job)[1]

    def prompt(title):
        print("\n" + title, flush=True)
        if args.pause:
            input("Press Enter to inject this fault… ")

    def crash(component):
        cid = command(compose + ["ps", "-q", component], True).stdout.strip()
        def restarts():
            return int(command(["docker", "inspect", "-f", "{{.RestartCount}}", cid], True).stdout)
        before = restarts()
        # Compose uses init:true. Kill exactly the known application child of init INSIDE
        # this newly created demo container. `compose stop` deliberately suppresses restart.
        match = "jobqueue.api:app" if component == "api" else "jobqueue.worker"
        kill = ("import os,signal; from pathlib import Path; "
                "pids=Path('/proc/1/task/1/children').read_text().split(); "
                f"p=[int(i) for i in pids if {match.encode()!r} in "
                "Path('/proc/'+i+'/cmdline').read_bytes().split(b'\\0')]; "
                "assert len(p)==1,p; os.kill(p[0],signal.SIGKILL)")
        command(compose + ["exec", "-T", component, "python", "-c", kill])
        wait(component + " container restarting", lambda: restarts() > before, 20)
        print(f"{component}: SIGKILL; container restart count {before} → {restarts()}", flush=True)

    try:
        command(compose + ["up", "--build", "-d", "--wait", "--wait-timeout", "90", "api", "worker"])
        print(f"Isolated local project: {project}; http://127.0.0.1:{port}", flush=True)
        prompt("A · Kill the API after the caller received a committed job ID.")
        body = {"handler": "sleep", "payload": {"seconds": 1}}
        job = accept(body, "api-crash")
        crash("api")
        wait("API ready", lambda: http("GET", "/health/ready")[0] == 200)
        assert accept(body, "api-crash") == job
        wait("job completed across API restart", lambda: status(job).get("state") == "succeeded")
        print(f"Same ID after reconnect: {job}; result succeeded.")

        prompt("B · Kill the worker after a side effect commits but BEFORE it acknowledges.")
        job = accept({"handler": "effect", "max_retries": 1, "backoff_base": 0, "backoff_cap": 0,
                      "timeout_seconds": 90, "payload": {"pause_after": 60}}, "worker-crash")
        wait("effect committed", lambda: sql(f"SELECT count(*) FROM demo_effects WHERE job_id='{job}'") == "1")
        crash("worker")
        wait("replacement execution", lambda: status(job).get("state") == "succeeded")
        row = status(job)
        outcomes = [a["outcome"] for a in row["attempts"]]
        effects = int(sql(f"SELECT count(*) FROM demo_effects WHERE job_id='{job}'"))
        assert outcomes == ["lease_expired", "success"] and effects == 1, (row, effects)
        print(f"{job}: {outcomes}; durable effects={effects}")

        prompt("C · Stop PostgreSQL. Prove intake cannot acknowledge uncommitted work.")
        command(compose + ["stop", "-t", "5", "db"])
        assert http("GET", "/health/live")[0] == 200
        wait("DB-unready response", lambda: http("GET", "/health/ready")[0] == 503)
        body = {"handler": "echo", "payload": {"after": "outage"}}
        assert http("POST", "/jobs", body, "db-outage")[0] == 503
        print("DB stopped: API is live, readiness=503, submission=503. No job ID promised.")
        command(compose + ["start", "db"])
        wait("API DB reconnected", lambda: http("GET", "/health/ready")[0] == 200)
        def retry():
            code, result = http("POST", "/jobs", body, "db-outage")
            return result["id"] if code == 202 else None
        resumed = wait("intake automatically reopened", retry)
        wait("recovered worker", lambda: status(resumed).get("state") == "succeeded")
        assert status(job)["state"] == "succeeded"
        print("Same-key retry succeeded after DB restart; earlier completed job remains visible.")
    finally:
        # Only the unique project and image created by THIS invocation are eligible for removal.
        subprocess.run(compose + ["down", "-v", "--remove-orphans"], env=env, cwd=ROOT, check=False)
        subprocess.run(["docker", "image", "rm", project + ":local"], env=env, cwd=ROOT, check=False)


if __name__ == "__main__":
    main()
