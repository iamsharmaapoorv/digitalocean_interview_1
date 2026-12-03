# Prove recovery while traffic continues

See [local measured results](local-evidence.md) for a completed reference, overload and triggered scaling rehearsal; those numbers are not a DigitalOcean benchmark.

The pass condition is not “the queue was empty after the load stopped.” The reference drill schedules 5/s for 60s, **50/s for 60s**, then **5/s for the entire next 300s**. One API replica; `sleep` handler; 0.25s simulated I/O, 1,000 ASCII pad bytes (payload about 1 KiB). Calls do not wait for worker completion. Each POST carries a unique `Idempotency-Key`; the benchmark deliberately does not retry and hide a rejection. The normal client should honor `Retry-After`, add jitter and reuse its key for ambiguous outcomes.

## What is measured

- k6 uses independent constant-arrival-rate scenarios. Any dropped iteration, missing/duplicate arrival sequence number, malformed reply, invalid observation or failed threshold fails the run. All 300 warm + **3,000 burst** + 1,500 recovery arrivals must receive `202` in reference mode. Both submission duration p95 and HTTP response-wait (TTFB) p95 must be <500ms by default; change `--p95-ms` only for an explicitly agreed SLO.
- A separate observer samples authenticated queue depth about every second and authenticated metrics about every five seconds throughout the traffic. The last 30s of warm load define the observed baseline ready maximum (must be ≤25 by default). Recovery time starts at second 120; look for at least three consecutive samples in that envelope **and remaining inside it through the final recovery sample**, with coverage through ≥416s. A post-run depth of zero cannot satisfy this check. Large sampling gaps fail the test.
- Every accepted ID, phase, arrival seq, timestamp and overload response is recorded in `events.ndjson`. After the traffic window the driver fetches **each distinct ID** via the caller status API, bounded to four concurrent GETs. Missing IDs/404s, duplicates, non-success states, or unreconciled jobs fail. This later polling verifies durability/completion; it never grants extra time for the backlog deadline.
- `result.json` includes peak ready depth, recovered time, accepted vs shed by phase, terminal state counts, submission/response-wait p95 in ms, maximum observed trailing-5-minute queue-wait p95 in seconds, peak trailing-60s completion rate, and aggregate API DB-pool wait deltas in seconds (not a per-request p95). Raw metrics also contain worker utilization, oldest-ready age, end-to-end p50/p95, arrivals/s and projected drain time. Keep raw timings: a peak completion rate isn't a claim about sustained capacity at all loads. The benchmark assumes no conflicting jobs/schedules and synchronized clocks.

## Local commands

For an unattended, apples-to-apples comparison, run `bash scripts/local-matrix.sh tests/load/artifacts/matrix`. It builds one image, runs `one`, `three`, `triggered`, `overload` **sequentially**, each with its own new Compose project and PostgreSQL volume, collects individual evidence and topology, then removes only those temporary resources. Allow at least 28 minutes plus reconciliation; nonzero exit means at least one experiment failed. To run selected cases: `bash scripts/local-matrix.sh tests/load/artifacts/small-matrix one three`. `MATRIX_PORT` defaults to 18086; `LOCAL_MATRIX_IMAGE` can select an existing local image to hold the binary constant. No `.env` or cloud token is needed.

Use an isolated, disposable Compose project. From the repository root in a POSIX-compatible shell, use unused output directories for each run:

```sh
export COMPOSE_PROJECT_NAME=opsdrill API_PORT=18084 QUEUE_IMAGE=durable-job-api:opsdrill
export BASE_URL=http://127.0.0.1:18084 API_TOKEN=local-api-only ADMIN_TOKEN=local-admin-only
export WORKER_SLOTS=4 ADMISSION_HIGH=6000 ADMISSION_LOW=4000
docker compose --env-file /dev/null build api
docker compose --env-file /dev/null up -d --wait --no-build api worker
python3 scripts/smoke.py
```

In the following commands native `k6` works without extra arguments if installed. With Docker add `--docker-network opsdrill_default --container-url http://api:8080` to each `scripts/run-drill.py` invocation. The host still uses `$BASE_URL` for ID reconciliation. Run the drills sequentially; do not compare throughput from concurrent drills sharing a machine or DB. Let pending work finish between runs; use a clean isolated DB per trial for a controlled comparison. Outputs under `tests/load/artifacts/` are local/ignored; archive them securely with image ID, topology, host resources, rates, thresholds and dates.

1. **One replica:** `python3 scripts/run-drill.py --initial-slots 4 --target-slots 4 --out tests/load/artifacts/one`. Collect even a failed SLO as evidence. Do not mask an insufficient worker count by raising the backlog envelope. In each saturated interval compute successful finishes/s from `jobs.csv` (`finished_at`), not POSTs/s.
2. **Three replicas pre-warmed:** `docker compose --env-file /dev/null up -d --wait --no-build --no-deps --scale worker=3 worker`, then `python3 scripts/run-drill.py --initial-slots 12 --target-slots 12 --out tests/load/artifacts/three`. Same API image/count, slots per worker, DB, payload and thresholds. Compare saturated completion and net drain rates, DB wait, queue latency and recovery duration.
3. **Triggered 1→3:** reset to one via `docker compose --env-file /dev/null up -d --wait --no-build --no-deps --scale worker=1 worker`. Start the following in two shells with the same exports, while the database and downstream have headroom. The second command waits for a **fresh** burst sample (not a timer):

   ```sh
   python3 scripts/run-drill.py --initial-slots 4 --target-slots 12 --out tests/load/artifacts/triggered
   # Second shell (create the output directory with run-drill.py, not here):
   python3 scripts/scale-at-backlog.py --events tests/load/artifacts/triggered/events.ndjson --ready 100 \
     -- docker compose --env-file /dev/null up -d --no-deps --no-build --scale worker=3 worker
   ```

   Save trigger output. Time from `request_unix` to `result.json:first_target_slots_unix_ms / 1000` includes replica startup and heartbeat observation (±metrics sample interval). Docker/DO accepting a request is **not** evidence new slots are executing. Check the command exit, subsequent completion rate and that the API replica count remained one.
4. **Above limit / slower handler:** use the three-worker topology; change only the admission watermarks first: `export ADMISSION_HIGH=80 ADMISSION_LOW=10`, then `docker compose --env-file /dev/null up -d --wait --no-deps --no-build api` (this recreates the API with those thresholds). Run:

   ```sh
   python3 scripts/run-drill.py --mode overload --seconds 0.75 --overload-rate 100 --admission-low 10 \
     --initial-slots 12 --target-slots 12 --out tests/load/artifacts/overload
   ```

   This is a separate experiment, not a reference-pass shortcut. The slower handler should still sustain >5/s at recovery. Require positive explicit burst `503` with `Retry-After`, no unexplained errors, a sampled closed gate then an open gate with pending ≤low, later newly accepted recovery POSTs, successful job finishes **during** the rejection interval, and success of **every** accepted ID. `429` is permitted for caller quota, but `429` alone does not demonstrate global backlog protection. No loss of acknowledged work is excused by overload. Revert thresholds afterwards. Run `--seconds 0.75` separately **without changing rate/watermarks** for like-for-like slower-handler capacity.
5. After a sustained normal backlog, scale worker count back down and `docker compose --env-file /dev/null down`; destroy the volume only if explicitly disposable. Keep `result.json`, `jobs.csv`, `k6-summary.json`, `events.ndjson` and trigger logs. Inspect `k6.log` on failure.

## Approved App Platform drill

Do not run against a customer's app/database. Follow the [release and cost checklist](deployment.md) first. Use a single approved API and a test-only managed PG16 DB, the same tested digest, DB plan, component shapes, pool settings, `WORKER_SLOTS=4` and no other workloads. Check p95, slots and pool wait during the warm period. From an external runner set `BASE_URL` to the approved HTTPS origin and inject the two distinct tokens from a secret manager. Run the same commands with native k6 (or Docker with `--docker-network bridge`; omit `--container-url`). Use `python3 scripts/deploy.py scale 1|3` for static trials. For the triggered trial substitute `-- python3 scripts/deploy.py scale 3` after the trigger command's `--ready 100`; save deployment ID, request/active times and observed slot time. Do not overlap releases with scaling. No native worker autoscaling on queue depth is assumed.

**Decision rule:** at 5/s completion during a 50/s, 60s burst, the extra backlog is 2,700. A 300s drain with continuing 5/s needs at least **14 successful finishes/s** after the burst, before overhead and scale delay. This is arithmetic, not measured capacity. For current remaining deadline `D`, choose capacity ≥ `arrival_rate + ready/D`; account for startup by subtracting measured startup time from `D`. Divide by **observed** sustainable finishes/s per replica with headroom, round up, and check DB/handler capacity before increasing workers.

- If slots are busy and DB connections/CPU/I/O/locks and downstream capacity have headroom, increase only workers. If the API's response wait or write slots saturate with an otherwise healthy DB, investigate the API independently. If DB pool waits or I/O are rising, cap concurrency, preserve inspection/lease/finish connections, allow explicit shedding and page; more workers can worsen recovery.
- Alert on oldest ready age/no progress, new dead letters, failed scrape and projected recovery >300s (see [rules](../.do/alerts.prom.yml)). During the burst the trailing net drain may be negative; interpret projection together with rate changes and remaining deadline. Stop the experiment for unrelated errors, DB safety limits, customer impact or exhausted cost budget. **Do not purge jobs to “recover.”**
- Before each approved run record region, cluster/standby SKU, API/worker SKUs, replica counts, slots, digest, actual timestamps and quote. After the run record the cloud result, costs and cleanup, including approved scale-down. Local observations do not establish cloud capacity or cloud startup latency.

## Measured local runs — 2026-12-03 UTC

Docker on ARM64, 10 shared vCPUs / 8,392,671,232 bytes available to the engine, no per-container CPU limits. One API; PostgreSQL 16 Alpine; k6 1.0.0; Python 3.12 image ID `sha256:31a590c66c1445d0202df7d8316e82a0c315b949850103f62769951d76e60450`. All timings below are **local**, not App Platform performance. Individual JSONL arrivals, raw depth/metrics samples and reconciled statuses are retained under `tests/load/artifacts/` on the test machine.

- **Original admission setting, triggered 1→3, FAIL** (`triggered`, 06:07 UTC). Four of the 3,000 burst submissions received explicit `503`; all 4,796 accepted IDs succeeded. Zero dropped k6 iterations. Ready peak 967, pre-burst ceiling 1, sustained recovery 32.214s after burst end. Submission p95 34.37ms; response-wait p95 33.63ms; peak rolling queue-wait p95 26.32s, peak trailing-60s completions 35.58/s, aggregate submission-pool wait 0.974s. At ready=119 the operator command took 0.502s; all 12 slots were observed 1.96s after the request. The 12-admission/24-HTTP-permit configuration did **not** meet the reference contract. Compose now bounds intake at 24 permits/32 HTTP write slots while keeping separate, bounded DB pools. This is measured tuning for a local test fixture, not a universal capacity recommendation.
