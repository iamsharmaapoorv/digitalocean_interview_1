"""Publish a compact, ID-free report from real raw drill artifacts, including their SHA-256s."""
import argparse
import bisect
import csv
import hashlib
import json
from datetime import datetime
from pathlib import Path


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("run", type=Path)
    p.add_argument("output", type=Path, help="new report file, never overwrite a failed trial")
    p.add_argument("--image-id", required=True, help="image ID actually tested")
    args = p.parse_args()
    files = ("result.json", "events.ndjson", "jobs.csv", "k6-summary.json", "k6.log")
    checksums = {f: hashlib.sha256((args.run / f).read_bytes()).hexdigest() for f in files}
    result = json.loads((args.run / "result.json").read_text())
    with (args.run / "jobs.csv").open() as f:
        finishes = sorted(datetime.fromisoformat(r["finished_at"].replace("Z", "+00:00")).timestamp() * 1000
                          for r in csv.DictReader(f) if r["state"] == "succeeded" and r["finished_at"])
    with (args.run / "events.ndjson").open() as f:
        samples = [e for line in f if (e := json.loads(line))["kind"] == "sample" and e["valid"]]
    duration, completed = 0, 0
    for a, b in zip(samples, samples[1:]):
        # Observed throughput under backlog, not the incoming rate or an instantaneous peak.
        if a["t"] >= 60 and b["t"] - a["t"] <= 2.5 and min(a["depth"]["ready"], b["depth"]["ready"]) >= 10:
            duration += (b["unix_ms"] - a["unix_ms"]) / 1000
            completed += bisect.bisect_right(finishes, b["unix_ms"]) - bisect.bisect_right(finishes, a["unix_ms"])
    report = {"run": args.run.name, "image_id": args.image_id, "scope": "local Docker; not App Platform",
              "observed_from_unix_ms": samples[0]["unix_ms"], "observed_through_unix_ms": samples[-1]["unix_ms"],
              "seconds_observed_with_ready_at_least_ten": round(duration, 3),
              "finishes_in_those_intervals": completed,
              "observed_backlogged_finishes_per_s": round(completed/duration, 3) if duration else None,
              "sha256": checksums, "result": result}
    args.output.parent.mkdir(exist_ok=True, parents=True)
    with args.output.open("x") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"{args.output}: passed={result['passed']}, observed_backlogged_finishes_per_s={report['observed_backlogged_finishes_per_s']}")


if __name__ == "__main__":
    main()
