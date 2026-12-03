"""Short saturation sample; complements, never substitutes for, the full open-loop drill."""
import argparse
import json
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from urllib.request import Request, urlopen


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--jobs", type=int, default=240)
    p.add_argument("--seconds", type=float, default=0.25)
    p.add_argument("--port", type=int, required=True, help="loopback-only demo API")
    args = p.parse_args()
    if not (20 <= args.jobs <= 1000 and 0 < args.seconds < 10):
        p.error("use 20–1000 jobs and a handler duration under 10 seconds")
    base = f"http://127.0.0.1:{args.port}"
    token = "Bearer " + os.environ["API_TOKEN"]
    group = str(uuid.uuid4())
    due = datetime.now(timezone.utc) + timedelta(seconds=max(6, args.jobs / 80 + 2))
    body = json.dumps({"handler": "sleep", "payload": {"seconds": args.seconds, "pad": "x"*1000},
                       "run_at": due.isoformat()}).encode()

    def submit(i):
        req = Request(base + "/jobs", data=body, headers={"Content-Type": "application/json",
                      "Authorization": token, "Idempotency-Key": f"{group}-{i}"})
        with urlopen(req, timeout=5) as r:
            return json.load(r)["status_url"]

    def get(path):
        with urlopen(Request(base + path, headers={"Authorization": token}), timeout=5) as r:
            return json.load(r)

    paths = []
    with ThreadPoolExecutor(4) as pool:
        # Pace the enqueue-only phase below caller quota; all become eligible together.
        for offset in range(0, args.jobs, 20):
            paths.extend(pool.map(submit, range(offset, min(offset + 20, args.jobs))))
            time.sleep(0.16)
        if datetime.now(timezone.utc) >= due:
            raise SystemExit("setup took too long to establish a simultaneous backlog")
        # FIFO within priority; poll the final submitted job, then verify every ID.
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            if get(paths[-1])["state"] == "succeeded":
                break
            time.sleep(0.25)
        pending = set(paths)
        results = []
        while pending and time.monotonic() < deadline:
            for path, row in zip(sorted(pending), pool.map(get, sorted(pending))):
                if row["state"] == "succeeded":
                    results.append(datetime.fromisoformat(row["finished_at"].replace("Z", "+00:00")))
                    pending.remove(path)
                elif row["state"] not in ("queued", "running"):
                    raise SystemExit(f"unexpected terminal state {row['state']}")
            if pending:
                time.sleep(0.25)
    if pending:
        raise SystemExit(f"{len(pending)} jobs did not finish")
    elapsed = (max(results) - due).total_seconds()
    print(json.dumps({"jobs": len(results), "handler_seconds": args.seconds, "elapsed_from_eligibility_s": elapsed,
                      "successful_jobs_per_s": round(len(results) / elapsed, 2)}))


if __name__ == "__main__":
    main()
