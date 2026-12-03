"""Approved releases and worker-only scaling. Never print the (secret-bearing) app spec."""
import argparse
import copy
import json
import os
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path
from urllib import error, request
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
API = "https://api.digitalocean.com/v2"


class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


HTTP = request.build_opener(NoRedirect())


def env(name):
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"missing {name}")
    return value


def api(method, path, body=None):
    req = request.Request(API + path, method=method, headers={
        "Authorization": "Bearer " + env("DO_TOKEN"), "Content-Type": "application/json",
    }, data=json.dumps(body).encode() if body is not None else None)
    try:
        with HTTP.open(req, timeout=30) as resp:
            return json.load(resp)
    except error.HTTPError as exc:
        # A validation error can echo an input secret; don't dump the body into CI logs.
        raise SystemExit(f"{method} {path}: HTTP {exc.code}; inspect the App Platform activity log") from None


def render(digest, count):
    import yaml  # CI pins PyYAML; scale uses stdlib only.
    class UniqueLoader(yaml.SafeLoader):
        def construct_mapping(self, node, deep=False):
            mapped = super().construct_mapping(node, deep=deep)
            if len(mapped) != len(node.value):
                raise ValueError(f"duplicate mapping key in app spec near line {node.start_mark.line + 1}")
            return mapped

    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise SystemExit("release requires an immutable sha256 registry digest")
    high, low = int(env("ADMISSION_HIGH")), int(env("ADMISSION_LOW"))
    if not (0 <= low < high and count >= 1 and int(env("WORKER_SLOTS")) >= 1):
        raise SystemExit("invalid thresholds, worker count or slots")
    if env("API_TOKEN") == env("ADMIN_TOKEN"):
        raise SystemExit("API_TOKEN and ADMIN_TOKEN must be distinct")
    # Replace parsed scalar nodes, not raw YAML. Tokens may contain YAML punctuation.
    values = {k: env(k) for k in ("REGION", "DB_CLUSTER", "DB_NAME", "DB_USER", "API_TOKEN",
              "ADMIN_TOKEN", "ADMISSION_HIGH", "ADMISSION_LOW", "REGISTRY", "REPOSITORY",
              "API_SIZE", "WORKER_SIZE", "WORKER_SLOTS")}
    values.update(DIGEST=digest, WORKER_COUNT=count)

    def replace(node):
        if isinstance(node, dict):
            return {k: replace(v) for k, v in node.items()}
        if isinstance(node, list):
            return [replace(v) for v in node]
        if isinstance(node, str) and node.startswith("__") and node.endswith("__"):
            return values[node[2:-2]]
        return node

    return replace(yaml.load((ROOT / ".do/app.yaml").read_text(), Loader=UniqueLoader))


def worker(spec):
    return next(w for w in spec["workers"] if w["name"] == "worker")


def verify_shape(spec, digest, count):
    for kind, name in (("services", "api"), ("workers", "worker"), ("jobs", "migrate")):
        parts = spec.get(kind, [])
        if len(parts) != 1 or parts[0]["name"] != name or parts[0].get("image", {}).get("digest") != digest:
            raise SystemExit(f"unexpected {kind} spec or digest; refusing release/scale")
    if spec["services"][0]["instance_count"] != 1 or spec["jobs"][0]["kind"] != "PRE_DEPLOY":
        raise SystemExit("expected one API and a PRE_DEPLOY migration")
    if worker(spec)["instance_count"] != count:
        raise SystemExit("unexpected worker count")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="op", required=True)
    release = sub.add_parser("release")
    release.add_argument("digest")
    release.add_argument("--allow-create", action="store_true", help="explicit first-time billable bootstrap")
    scale = sub.add_parser("scale")
    scale.add_argument("count", type=int)
    args = parser.parse_args()
    app_id = os.environ.get("APP_ID") or ""
    if app_id:
        app_id = str(uuid.UUID(app_id))
    if not app_id and (args.op != "release" or not args.allow_create):
        raise SystemExit("set APP_ID; no app will be created without explicit bootstrap approval")
    start = time.monotonic()
    old = api("GET", f"/apps/{app_id}")["app"] if app_id else {}
    if old.get("pending_deployment") or old.get("in_progress_deployment"):
        raise SystemExit("another deployment is running; retry after it settles")
    previous_ids = {d["id"] for d in api("GET", f"/apps/{app_id}/deployments?per_page=20")["deployments"]} if old else set()
    previous_ids.add((old.get("active_deployment") or {}).get("id"))
    if old and old["spec"]["name"] != "durable-job-api":
        raise SystemExit("APP_ID does not identify durable-job-api")
    if args.op == "release":
        digest = args.digest
        # An application release must not undo an operator's current worker scale.
        count = worker(old["spec"])["instance_count"] if old else int(os.environ.get("WORKER_COUNT") or 1)
        spec = render(digest, count)
    else:
        if args.count < 1:
            raise SystemExit("scale count must be at least one")
        spec = copy.deepcopy(old["spec"])  # Preserves encrypted env values and all other settings.
        digest = spec["services"][0]["image"]["digest"]
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise SystemExit("refusing to scale a mutable image")
        if worker(spec)["instance_count"] == args.count:
            raise SystemExit("worker count already set; no scaling event to time")
        count = worker(spec)["instance_count"] = args.count
    verify_shape(spec, digest, count)
    print(f"request_unix={time.time():.3f} digest={digest} api=1 worker_target={count}", flush=True)
    app = (api("PUT", f"/apps/{app_id}", {"spec": spec}) if old else
           api("POST", "/apps", {"spec": spec}))["app"]
    app_id = app["id"]
    print(f"app_id={app_id}", flush=True)
    # Follow the deployment created by this request, not the next arbitrary ACTIVE deployment.
    deployment = (app.get("pending_deployment") or app.get("in_progress_deployment") or
                  app.get("active_deployment") or {})
    deployment_id = deployment.get("id")
    if not deployment_id or deployment_id in previous_ids:
        # A spec write can return before the asynchronously created deployment is visible.
        # Never mistake an older ACTIVE deployment for this release.
        deployment_id = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            ds = api("GET", f"/apps/{app_id}/deployments?per_page=20")["deployments"]
            fresh = [d for d in ds if d["id"] not in previous_ids]
            if len(fresh) > 1:
                raise SystemExit("multiple new deployments; cannot attribute this change safely")
            if fresh:
                deployment_id = fresh[0]["id"]
                break
            time.sleep(2)
        if not deployment_id:
            raise SystemExit("no attributable new deployment; inspect app activity, do not report success")
    print(f"deployment_id={deployment_id}", flush=True)
    last_phase = None
    while time.monotonic() - start < 1200:
        d = api("GET", f"/apps/{app_id}/deployments/{deployment_id}")["deployment"]
        if d["phase"] != last_phase:
            print(f"elapsed_s={time.monotonic()-start:.1f} phase={d['phase']}", flush=True)
            last_phase = d["phase"]
        if d["phase"] == "ACTIVE":
            verify_shape(d["spec"], digest, count)
            print(f"active_unix={time.time():.3f} elapsed_s={time.monotonic()-start:.1f}", flush=True)
            if args.op == "release":
                live = api("GET", f"/apps/{app_id}")["app"]
                if (live.get("active_deployment") or {}).get("id") != deployment_id:
                    raise SystemExit("active deployment changed; refusing smoke on an unattributed revision")
                origin = live.get("default_ingress") or ""
                url = urlsplit(origin if "://" in origin else "https://" + origin)
                if (url.scheme != "https" or not (url.hostname or "").endswith(".ondigitalocean.app")
                        or url.username or url.password or url.port is not None):
                    raise SystemExit("missing/unexpected DigitalOcean-assigned HTTPS ingress; verify manually")
                subprocess.run([sys.executable, str(ROOT / "scripts/smoke.py")], check=True,
                               env={"BASE_URL": "https://" + url.hostname, "API_TOKEN": env("API_TOKEN"),
                                    "ADMIN_TOKEN": env("ADMIN_TOKEN")})
            return
        if d["phase"] in ("ERROR", "CANCELED", "SUPERSEDED"):
            raise SystemExit("deployment did not become active")
        time.sleep(3)
    raise SystemExit("timed out waiting for this deployment to become ACTIVE")


if __name__ == "__main__":
    main()
