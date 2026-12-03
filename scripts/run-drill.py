"""Time a real 420-second open-loop drill, sample while traffic runs, reconcile every ACK."""
import argparse
import csv
import json
import math
import os
import shutil
import subprocess
import sys
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from urllib import error, request

ROOT = Path(__file__).resolve().parents[1]
K6_IMAGE = "grafana/k6:1.0.0"


class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


HTTP = request.build_opener(NoRedirect())


def load_events(path):
    with path.open() as f:
        return [json.loads(line) for line in f if line.strip()]


def read_job(base, token, job_id):
    req = request.Request(base + "/jobs/" + str(uuid.UUID(job_id)),
                          headers={"Authorization": "Bearer " + token})
    try:
        with HTTP.open(req, timeout=5) as r:
            job = json.load(r)
        if job["id"] != job_id:
            return job_id, "wrong_id", None
        return job_id, job["state"], job.get("finished_at")
    except error.HTTPError as e:
        return job_id, "not_found" if e.code == 404 else f"http_{e.code}", None
    except (OSError, ValueError, KeyError) as e:
        return job_id, type(e).__name__, None


def reconcile(base, token, ids, dest, deadline):
    pending = set(ids)
    last = {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        while pending and time.monotonic() < deadline:
            remaining = sorted(pending)
            for offset in range(0, len(remaining), 4):
                if time.monotonic() >= deadline:
                    break
                for job_id, state, finish in pool.map(lambda i: read_job(base, token, i), remaining[offset:offset+4]):
                    last[job_id] = (state, finish)
                    if state in ("succeeded", "dead_lettered", "failed", "cancelled", "not_found", "wrong_id"):
                        pending.remove(job_id)
            if pending:
                time.sleep(2)
    with dest.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "state", "finished_at"])
        for i in sorted(ids):
            writer.writerow([i, *last.get(i, ("unverified", None))])
    return last


def finite(values):
    return [float(v) for v in values if v is not None and math.isfinite(float(v))]


def assess(args, events, jobs, k6, code):
    problems = []
    def require(ok, msg):
        if not ok:
            problems.append(msg)
    posts = [e for e in events if e["kind"] == "submit"]
    ack = [p for p in posts if p["status"] == 202]
    samples = [e for e in events if e["kind"] == "sample" and e["valid"]]
    metrics = [s for s in samples if s.get("metrics")]
    rate = args.overload_rate if args.mode == "overload" else 50
    expected = {"warm": 300, "burst": rate * 60, "recover": 1500}
    require(code == 0, f"k6 exited {code}; inspect k6-summary.json and k6.log")
    require(all(e.get("valid") for e in events), "invalid HTTP reply or observation")
    for phase, n in expected.items():
        ids = [p["seq"] for p in posts if p["phase"] == phase]
        require(len(ids) == n and set(ids) == set(range(n)), f"missing/duplicate {phase} arrivals (expected {n})")
    require(len(ack) == len(jobs) and len(ack) > 0, "missing or duplicate accepted IDs")
    states = Counter(s for s, _ in jobs.values())
    require(states == {"succeeded": len(ack)}, "not all accepted IDs reached succeeded")
    require(len(samples) >= 300 and samples[0]["t"] < 5 and samples[-1]["t"] >= 416 and
            all(b["t"] - a["t"] < 6 for a, b in zip(samples, samples[1:])), "depth sample coverage incomplete")
    pre = [s for s in samples if 30 <= s["t"] < 60]
    recovery = [s for s in samples if 120 <= s["t"] < 420]
    require(bool(recovery and recovery[-1]["t"] >= 416), "missing end-of-window sample while arrivals still run")
    limit = max((s["depth"]["ready"] for s in pre), default=-1)
    require(len(pre) >= 15 and 0 <= limit <= args.baseline_cap, "pre-burst backlog missing or baseline unstable")
    # First sample after which depth stays within the observed pre-burst envelope
    # until traffic ends (at least three samples). Don't wait for arrivals to stop.
    streak = []
    for s in recovery:
        if s["depth"]["ready"] <= limit:
            streak.append(s)
        else:
            streak = []
    recovery_s = round(streak[0]["t"] - 120, 3) if len(streak) >= 3 else None
    require(recovery_s is not None, "backlog did not return to baseline during the 300s recovery")
    require(len(metrics) >= 55, "authenticated metrics samples missing")
    shed = [p for p in posts if p["status"] in (429, 503)]
    overload_progress = None
    if args.mode == "overload":
        closed = [s for s in metrics if s["metrics"].get("jobqueue_admission_closed") == "1"]
        opened = [s for s in metrics if closed and s["t"] > closed[0]["t"] and
                  s["metrics"].get("jobqueue_admission_closed") == "0" and
                  s["depth"]["ready"] + s["depth"]["delayed"] <= args.admission_low]
        require(bool(closed and opened), "global admission did not demonstrably close and reopen below low water")
        require(any(p["phase"] == "burst" and p["status"] == 503 and p["valid"] for p in shed),
                "burst did not trigger an explicit 503 / Retry-After")
        require(bool(opened and any(p["t"] > opened[0]["t"] and p["phase"] == "recover" for p in ack)),
                "no new accepted recovery submission after reopening")
        if shed:
            finish = [datetime.fromisoformat(f.replace("Z", "+00:00")).timestamp() * 1000
                      for state, f in jobs.values() if state == "succeeded" and f]
            start, end = min(p["unix_ms"] for p in shed), max(p["unix_ms"] for p in shed)
            overload_progress = sum(start <= t <= end for t in finish)
        require(bool(overload_progress), "accepted jobs did not finish during the rejection interval")
    else:
        require(len(ack) == sum(expected.values()), "reference requires every valid submission accepted")

    def series(name, window=None):
        return finite(s["metrics"].get(name) for s in metrics if window is None or window[0] <= s["t"] < window[1])
    def peak(name):
        return max(series(name), default=None)
    pool_wait = {}
    for pool in ("submissions", "inspection"):
        vals = series(f'jobqueue_pool_wait_seconds_total{{pool="{pool}"}}')
        # Handle a counter reset on API restart.
        pool_wait[pool] = round(sum(b-a if b >= a else b for a, b in zip(vals, vals[1:])), 6) if vals else None
    def p95(name):
        metric = k6.get("metrics", {}).get(name, {})
        return metric.get("values", metric).get("p(95)")
    for name in ("http_req_duration{name:submit}", "http_req_waiting{name:submit}"):
        require(p95(name) is not None and p95(name) < args.p95_ms, f"missing or failed {name} SLO")
    slot_series = [(s["t"], float(s["metrics"]["jobqueue_worker_slots"])) for s in metrics]
    if args.initial_slots:
        require(any(n == args.initial_slots and 30 <= t < 60 for t, n in slot_series), "pre-burst slot count not observed")
    target_time = next((t for t, n in slot_series if n == args.target_slots and t >= 60), None)
    if args.target_slots:
        require(target_time is not None, "target slots not observed while load was running")
        require(all(n == args.target_slots for t, n in slot_series if t >= 405), "target slots not sustained at end")
    return {"passed": not problems, "failures": problems, "mode": args.mode, "handler_seconds": args.seconds,
            "expected_arrivals": expected, "responses": {p: dict(Counter(e["status"] for e in posts if e["phase"] == p))
                                                       for p in expected}, "accepted_ids": len(ack),
            "final_states": dict(states), "successful_finishes_during_rejection": overload_progress,
            "preburst_ready_max": limit, "peak_ready": max((s["depth"]["ready"] for s in samples), default=None),
            "recovered_after_burst_seconds": recovery_s, "first_target_slots_elapsed_s": target_time,
            "first_target_slots_unix_ms": next((s["unix_ms"] for s in metrics if s["t"] == target_time), None),
            "submit_p95_ms": p95("http_req_duration{name:submit}"), "response_wait_p95_ms": p95("http_req_waiting{name:submit}"),
            "max_observed_rolling_queue_wait_p95_s": peak('jobqueue_queue_wait_seconds{quantile="0.95"}'),
            "max_observed_60s_completion_rate_per_s": peak("jobqueue_completion_rate"),
            "aggregate_pool_wait_s": pool_wait, "metrics_samples": len(metrics), "depth_samples": len(samples)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True, help="new directory for durable evidence")
    p.add_argument("--mode", choices=["reference", "overload"], default="reference")
    p.add_argument("--seconds", type=float, default=.25)
    p.add_argument("--overload-rate", type=int, default=100)
    p.add_argument("--admission-low", type=int, default=10, help="actual API low water for overload check")
    p.add_argument("--baseline-cap", type=int, default=25)
    p.add_argument("--p95-ms", type=float, default=500)
    p.add_argument("--reconcile-seconds", type=int, default=600)
    p.add_argument("--initial-slots", type=int)
    p.add_argument("--target-slots", type=int)
    p.add_argument("--docker-network", help="use pinned k6 container on this Docker network")
    p.add_argument("--container-url", help="API URL as seen by container (defaults to BASE_URL)")
    args = p.parse_args()
    if not (0 <= args.seconds < 30 and args.overload_rate > 0 and args.reconcile_seconds > 0):
        p.error("invalid rate, timeout or handler duration")
    base = os.environ.get("BASE_URL", "http://127.0.0.1:8080").rstrip("/")
    env = dict(os.environ, BASE_URL=base, RUN_ID=uuid.uuid4().hex, HANDLER_SECONDS=str(args.seconds),
               OVERLOAD_RATE=str(args.overload_rate), DRILL_MODE=args.mode, SUBMIT_P95_MS=str(args.p95_ms))
    for key in ("API_TOKEN", "ADMIN_TOKEN"):
        if not env.get(key):
            p.error(f"set {key}; do not put credentials in the command line")
    where = args.out.resolve()
    where.mkdir(parents=True, exist_ok=False)
    if args.docker_network:
        # Explicit environment allowlist. No Docker socket, cloud credentials or repo mount.
        env["BASE_URL"] = args.container_url or base
        cmd = ["docker", "run", "--rm", "--network", args.docker_network, "--user", f"{os.getuid()}:{os.getgid()}",
               "-v", f"{ROOT}/tests/load:/load:ro", "-v", f"{where}:/evidence"]
        for k in ("BASE_URL", "RUN_ID", "HANDLER_SECONDS", "OVERLOAD_RATE", "DRILL_MODE", "SUBMIT_P95_MS",
                  "API_TOKEN", "ADMIN_TOKEN"):
            cmd.extend(["-e", k])
        cmd.extend([K6_IMAGE, "run", "--quiet", "--log-format", "raw", "--console-output", "/evidence/events.ndjson",
                    "--summary-export", "/evidence/k6-summary.json", "/load/spike.js"])
    else:
        if not shutil.which("k6"):
            p.error("install k6 or supply --docker-network")
        cmd = ["k6", "run", "--quiet", "--log-format", "raw", "--console-output", str(where / "events.ndjson"),
               "--summary-export", str(where / "k6-summary.json"), str(ROOT / "tests/load/spike.js")]
    print(f"Drill started; watch {where}/events.ndjson", flush=True)
    with (where / "k6.log").open("w") as log:
        code = subprocess.run(cmd, env=env, stdout=log, stderr=subprocess.STDOUT).returncode
    if not (where / "k6-summary.json").is_file() or not (where / "events.ndjson").is_file():
        sys.exit(f"k6 produced incomplete evidence; see {where}/k6.log")
    events = load_events(where / "events.ndjson")
    ids = set()
    for event in events:
        if event["kind"] == "submit" and event["status"] == 202:
            try:  # Even a malformed status_url must not exempt a parseable acknowledged ID.
                ids.add(str(uuid.UUID(str(event.get("id")))))
            except ValueError:
                pass  # The invalid response and missing ID explicitly fail assess().
    jobs = reconcile(base, env["API_TOKEN"], ids, where / "jobs.csv", time.monotonic() + args.reconcile_seconds)
    report = assess(args, events, jobs, json.loads((where / "k6-summary.json").read_text()), code)
    text = json.dumps(report, indent=2)
    (where / "result.json").write_text(text + "\n")
    print(text)
    sys.exit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()
