"""Time a single pre-approved worker scale command when the observed burst crosses a threshold."""
import argparse
import json
import subprocess
import time
from pathlib import Path


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--events", type=Path, required=True, help="new drill's events.ndjson")
    p.add_argument("--ready", type=int, default=100)
    p.add_argument("command", nargs=argparse.REMAINDER, help="-- followed by approved scale command and arguments")
    args = p.parse_args()
    cmd = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not cmd or args.ready < 1:
        p.error("provide a positive trigger and explicit command")
    deadline = time.monotonic() + 180
    while not args.events.exists() and time.monotonic() < deadline:
        time.sleep(0.25)
    with args.events.open() as events:
        while time.monotonic() < deadline:
            pos = events.tell()
            line = events.readline()
            if not line.endswith("\n"):
                events.seek(pos)
                time.sleep(0.25)
                continue
            event = json.loads(line)
            if event["kind"] != "sample" or not event["valid"] or not 60 <= event["t"] < 120:
                continue
            # Never react to stale evidence from a previous drill.
            if abs(time.time() - event["unix_ms"] / 1000) > 5 or event["depth"]["ready"] < args.ready:
                continue
            start = time.time()
            print(f"trigger_ready={event['depth']['ready']} sample_unix_ms={event['unix_ms']} "
                  f"request_unix={start:.3f}", flush=True)
            proc = subprocess.run(cmd)
            print(f"scale_command_exit={proc.returncode} command_elapsed_s={time.time()-start:.3f}", flush=True)
            raise SystemExit(proc.returncode)
    raise SystemExit("no fresh qualifying burst sample; no change requested")


if __name__ == "__main__":
    main()
