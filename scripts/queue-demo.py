"""Presenter demo for the durable queue. Python standard library only."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import http.client
import json
import os
from pathlib import Path
import ssl
import sys
import threading
import time
from urllib.parse import urlsplit
from uuid import UUID, uuid4


ROOT = Path(__file__).resolve().parents[1]
CLOUD = "https://durable-job-api-86wpw.ondigitalocean.app"
RUNS = ROOT / "artifacts" / "queue-demo"


class API:
    def __init__(self, base):
        u = urlsplit(base)
        if base != CLOUD and not (u.scheme == "http" and u.hostname == "127.0.0.1" and u.port
                                  and not (u.username or u.password or u.path or u.query or u.fragment)):
            raise ValueError("Use this interview app's HTTPS origin or http://127.0.0.1:PORT.")
        self.base, self.url, self.local = base, u, threading.local()
        self.tokens = {k: os.environ.get(k) for k in ("API_TOKEN", "ADMIN_TOKEN")}
        if base == CLOUD:
            helper = ROOT / "artifacts" / "interview-cloud-setup"
            if (helper / "demo_access.py").is_file():
                sys.path.insert(0, str(helper))
                from demo_access import read_app_tokens
                self.tokens = read_app_tokens()
        if not all(self.tokens.values()):
            raise ValueError("Supply API_TOKEN and ADMIN_TOKEN privately for this deployment.")
        self.tls = ssl.create_default_context()

    def call(self, path, *, body=None, key=None, operator=False):
        headers = {"Authorization": "Bearer " + self.tokens["ADMIN_TOKEN" if operator else "API_TOKEN"]}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers.update({"Content-Type": "application/json", "Idempotency-Key": key})
        for attempt in range(4):
            conn = getattr(self.local, "conn", None)
            if conn is None:
                conn = (http.client.HTTPSConnection(self.url.hostname, timeout=10, context=self.tls)
                        if self.url.scheme == "https" else
                        http.client.HTTPConnection(self.url.hostname, self.url.port, timeout=10))
                self.local.conn = conn
            delay = 2 ** attempt
            try:
                conn.request("GET" if data is None else "POST", path, data, headers)
                res = conn.getresponse()
                raw = res.read()
                if res.status == (200 if data is None else 202):
                    return json.loads(raw)
                problem = f"HTTP {res.status} on {path}"
                if res.status not in (429, 502, 503, 504):
                    raise RuntimeError(problem)  # Including redirects: never forward credentials.
                retry_after = res.getheader("Retry-After", "")
                if retry_after.isdigit():
                    delay = max(delay, int(retry_after))
            except ssl.SSLError:
                raise
            except (OSError, http.client.HTTPException) as exc:
                conn.close()
                self.local.conn = None
                problem = f"{type(exc).__name__} on {path}"
            if attempt == 3 or delay > 10:
                raise RuntimeError(problem)
            time.sleep(delay)  # Same idempotency key and bytes if the POST response was lost.


def show(label, value):
    print(label, json.dumps(value, separators=(",", ":")), flush=True)


def submit(api, pool, ledger, run_id, group, count, run_at=None):
    def one(i):
        key = f"{run_id}:{group}:{i}"
        body = {"handler": "echo", "payload": {"demo": group, "n": i}}
        if run_at:
            body["run_at"] = run_at
        row = {"group": group, "n": i}
        try:
            row["id"] = str(UUID(api.call("/jobs", body=body, key=key)["id"]))
        except RuntimeError as err:
            row["not_confirmed"] = str(err)
        return row

    ids, failures = [], 0
    for start in range(1, count + 1, 100):
        stop = min(start + 99, count)
        for row in pool.map(one, range(start, stop + 1)):
            ledger.write(json.dumps(row) + "\n")
            if "id" in row:
                ids.append(row["id"])
            else:
                failures += 1
                show("Not confirmed:", row)
        ledger.flush()
        if count >= 500 and (stop % 500 == 0 or stop == count):
            print(f"{group}: {len(ids)}/{count} acknowledged", flush=True)
        if failures >= 10 or (not ids and failures):
            break  # Stop a failing burst; don't keep hitting an unhealthy deployment.
    print(f"{group}: {len(ids)} accepted, {failures} not confirmed, "
          f"{count-len(ids)-failures} not attempted", flush=True)
    return ids


def statuses(api, pool, ids, label):
    def get(job_id):
        row = api.call("/jobs/" + str(UUID(job_id)))
        return {k: row[k] for k in ("id", "state", "attempt_count", "run_at", "result")}
    rows = list(pool.map(get, ids))
    for row in rows:
        show(label, row)
    show(f"{label} totals:", dict(Counter(row["state"] for row in rows)))
    return rows


def inspect_queue(api, dead_letters=False):
    path = "/queue/dead-letters?limit=20" if dead_letters else "/queue/depth"
    show("DLQ (first page):" if dead_letters else "Queue depth:", api.call(path, operator=True))


def refresh(api, pool, wanted):
    files = (sorted(RUNS.glob("*.jsonl"), key=lambda f: f.stat().st_mtime_ns, reverse=True)
             if wanted == "latest" else [RUNS / f"{UUID(wanted)}.jsonl"])
    for file in files:
        with file.open() as ledger:
            meta = json.loads(next(ledger))
            if meta["origin"] != api.base:
                continue
            rows = [json.loads(line) for line in ledger if line.endswith("\n")]
        print("Read-only status refresh for", file.stem)
        for group in ("single", "batch50", "delayed"):
            statuses(api, pool, [r["id"] for r in rows if r["group"] == group and "id" in r], group)
        return
    raise ValueError("No matching demo run for this origin.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=CLOUD, help="defaults to this project's DigitalOcean app")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--burst", type=int, default=0, metavar="N", help="also submit N jobs (1–5000)")
    mode.add_argument("--status", nargs="?", const="latest", metavar="RUN_ID", help="refresh saved IDs; no submissions")
    mode.add_argument("--depth", action="store_true", help="only fetch queue depth")
    mode.add_argument("--dlq", action="store_true", help="only fetch dead letters")
    parser.add_argument("--pause", action="store_true", help="wait for Enter before each stage")
    args = parser.parse_args()
    if not 0 <= args.burst <= 5000:
        parser.error("--burst must be between 0 and 5000")
    api = API(args.base_url.rstrip("/"))

    def step(text):
        print("\n" + text, flush=True)
        if args.pause:
            input("Press Enter to run this step… ")

    if args.depth or args.dlq:
        return inspect_queue(api, args.dlq)
    with ThreadPoolExecutor(max_workers=12) as pool:
        if args.status:
            return refresh(api, pool, args.status)
        run_id = str(uuid4())
        RUNS.mkdir(parents=True, exist_ok=True)
        file = RUNS / f"{run_id}.jsonl"
        target = "" if api.base == CLOUD else f" --base-url {api.base}"
        print(f"Target: {api.base}\nReceipts: {file}\nRefresh later: python3 scripts/queue-demo.py{target} --status {run_id}",
              flush=True)
        incomplete = False
        with file.open("x", buffering=1) as ledger:
            ledger.write(json.dumps({"origin": api.base, "run": run_id}) + "\n")
            inspect_queue(api)  # Check the operator credential before creating any jobs.
            for group, count, title in (("single", 1, "1. Submit one job and fetch its status."),
                                        ("batch50", 50, "2. Submit 50 jobs and fetch each status."),
                                        ("delayed", 1, "3. Submit a job due in five minutes and fetch its status.")):
                step(title)
                due = (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat() if group == "delayed" else None
                ids = submit(api, pool, ledger, run_id, group, count, due)
                if not ids:
                    raise RuntimeError(f"No {group} submissions acknowledged; stopping before later writes.")
                statuses(api, pool, ids, group)
                incomplete |= len(ids) != count
            if args.burst:
                step(f"4. Submit {args.burst:,} jobs; compare depth before and after.")
                inspect_queue(api)
                accepted = submit(api, pool, ledger, run_id, "burst", args.burst)
                incomplete |= len(accepted) != args.burst
                inspect_queue(api)
            step("Fetch the dead-letter queue.")
            inspect_queue(api, True)
        if incomplete:
            raise RuntimeError("Not every requested job was acknowledged; see the saved receipts.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError) as exc:
        raise SystemExit(str(exc)) from None
