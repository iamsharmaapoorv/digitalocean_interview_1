"""Fingerprint terminal canaries on the primary; compare them on an isolated restored DB."""
import argparse
import hashlib
import json
import os
from pathlib import Path
from uuid import UUID

import psycopg


def snapshot(dsn, ids):
    with psycopg.connect(dsn) as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        c.execute("SET LOCAL TIME ZONE 'UTC'")
        migrations = c.execute("SELECT version,checksum FROM schema_migrations ORDER BY version").fetchall()
        if not migrations:
            raise SystemExit("migration history is empty")
        content = {}
        for i in ids:
            job = c.execute("SELECT state, attempt_count, to_jsonb(j) FROM jobs j WHERE id=%s", (i,)).fetchone()
            if not job or job[0] not in ("succeeded", "dead_lettered", "failed", "cancelled"):
                raise SystemExit(f"missing/nonterminal canary {i}")
            attempts = c.execute("SELECT to_jsonb(a) FROM job_attempts a WHERE job_id=%s ORDER BY attempt_no",
                                 (i,)).fetchall()
            if len(attempts) != job[1]:
                raise SystemExit(f"attempt count mismatch: {i}")
            effects = c.execute("SELECT to_jsonb(e) FROM demo_effects e WHERE job_id=%s", (i,)).fetchall()
            data = json.dumps([job[2], attempts, effects], sort_keys=True, separators=(",", ":")).encode()
            content[str(i)] = {"state": job[0], "attempts": len(attempts), "effects": len(effects),
                               "sha256": hashlib.sha256(data).hexdigest()}
        return {"migrations": [list(row) for row in migrations], "canaries": content}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("op", choices=["capture", "verify"])
    p.add_argument("manifest", type=Path)
    p.add_argument("ids", nargs="*", type=UUID)
    args = p.parse_args()
    if args.op == "capture":
        if not args.ids:
            p.error("provide at least one terminal canary ID")
        snap = snapshot(os.environ["DATABASE_URL"], args.ids)
        with args.manifest.open("x") as f:
            json.dump(snap, f, indent=2)
    else:
        if args.ids:
            p.error("verify reads the canary list from the manifest")
        snap = json.loads(args.manifest.read_text())
        got = snapshot(os.environ["RESTORED_DATABASE_URL"], [UUID(i) for i in snap["canaries"]])
        if got != snap:
            raise SystemExit("restored canary rows, effects, attempt history or migration checksums differ")
    print(f"{args.op} OK: {len(snap['canaries'])} canaries; {len(snap['migrations'])} migrations")


if __name__ == "__main__":
    main()
