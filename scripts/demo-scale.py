"""Reproduce the *operator step* on an explicitly named LOCAL Compose demo."""
import argparse
import json
import os
import subprocess
import time
from threading import Event
from urllib.request import Request, urlopen


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--project", required=True, help="an isolated Compose project created for this drill")
    p.add_argument("--from-port", type=int, required=True)
    p.add_argument("--ready-trigger", type=int, default=75)
    args = p.parse_args()
    url = f"http://127.0.0.1:{args.from_port}/queue/depth"
    req = Request(url, headers={"Authorization": "Bearer " + os.environ["ADMIN_TOKEN"]})
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        with urlopen(req, timeout=3) as r:
            depth = json.load(r)["ready"]
        if depth >= args.ready_trigger:
            break
        Event().wait(1)
    else:
        raise SystemExit("threshold not reached; no scale change")
    print(json.dumps({"requested_unix_ms": int(time.time() * 1000), "ready": depth}), flush=True)
    subprocess.run(["docker", "compose", "--env-file", "/dev/null", "-p", args.project, "up", "-d",
                    "--no-deps", "--no-build", "--scale", "worker=3", "worker"], check=True)
    print(json.dumps({"compose_returned_unix_ms": int(time.time() * 1000)}))


if __name__ == "__main__":
    main()
