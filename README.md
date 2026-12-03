# Durable Job API

A FastAPI service and independent workers share a PostgreSQL queue. `POST /jobs` returns `202 Accepted` **after the insert commits**. No handler runs in the request process, and no separate broker publish can get lost between two writes. [Requirements](GOAL.md) · [Deployment and restore](docs/deployment.md) · [Spike drill](docs/spike-runbook.md)

**Presenting?** Open the [architecture picture](docs/ARCHITECTURE.md), then follow the [five-minute live walkthrough](docs/WALKTHROUGH.md). The [longer interview notes and Q&A](docs/interview-walkthrough.md) are optional.

## Run locally

Requires Docker with Compose. Run these commands in this repository, **not** its parent. The Compose credentials are for loopback development only; no GitHub or DigitalOcean tokens are needed.

```sh
docker compose --env-file /dev/null up --build -d --wait api worker
curl -i http://localhost:8080/jobs \
  -H 'Authorization: Bearer local-api-only' \
  -H 'Idempotency-Key: demo-1' -H 'Content-Type: application/json' \
  -d '{"handler":"echo","payload":{"message":"hello"},"max_retries":2,"timeout_seconds":5}'
# GET the Location from the 202 response:
curl -H 'Authorization: Bearer local-api-only' http://localhost:8080/jobs/<job-id>
curl -H 'Authorization: Bearer local-admin-only' http://localhost:8080/queue/depth
docker compose --env-file /dev/null up -d --no-deps --scale worker=3 worker
docker compose --env-file /dev/null down   # keep the PostgreSQL data volume
```

Replace `<job-id>` with the UUID. The interactive HTTP contract is at `/docs`. For host-based development: install `requirements-dev.txt` in a virtual environment, set `PYTHONPATH=src`, `DATABASE_URL`, `API_TOKEN`, and a distinct `ADMIN_TOKEN`. Run `python -m jobqueue.migrate` once, then `uvicorn jobqueue.api:app` and `python -m jobqueue.worker` as **separate processes**. Use TLS and secret injection for any nonlocal deployment.

In Swagger (`/docs`), click **Authorize**. Paste the raw API token into **CallerToken** for jobs and schedules, or the admin token into **OperatorToken** for queue depth, dead letters, and metrics. Do not include `Bearer `; Swagger adds it. The two credentials can be entered separately in the same session. Use **Logout** in that dialog when finished. Do not put credentials in the URL or share screenshots of request headers.

## Lifecycle

```mermaid
flowchart TD
    post["Caller: POST /jobs"] --> api["FastAPI: authenticate, validate, admit"]
    api -->|commit| queued["PostgreSQL: queued job, run_at"]
    queued -.->|202 with status URL| caller["Caller"]
    cron["UTC scheduler in worker"] -->|one occurrence per slot| queued
    queued -->|due, claim and record attempt| worker["Worker: leased attempt"]
    worker --> child["Isolated handler process"]
    child -->|success and valid token| result["PostgreSQL: succeeded + result"]
    child -->|permanent error| failed["PostgreSQL: failed"]
    child -->|timeout or transient error| retry{"Retry budget left?"}
    worker -.->|crash: lease expires| retry
    retry -->|yes: persist jittered run_at| queued
    retry -->|no| dlq["PostgreSQL: dead_lettered"]
    queued -->|cancel before claim| cancelled["PostgreSQL: cancelled"]
    caller -->|GET /jobs/id| status["Status reads the job and attempt history in one snapshot"]
```

**Delivery boundary.** Commit makes the job durable; acknowledgement does not mean success. With a healthy durable DB, returning workers, and a remaining retry budget, an unacknowledged lease is reclaimed. A worker can die *after a claim but before entering the handler*, so bounded retries cannot unconditionally guarantee a handler invocation. An explicit cancellation can also prevent execution. If all database copies are lost, recovery is limited by the backup recovery point. Clients retry ambiguous submissions using the same idempotency key.

A claim increments `attempt_count` and assigns a new token. An expired or replaced token cannot renew or complete the job. At most `1 + max_retries` claims occur per job; a handler may still have committed an **external** side effect just before losing its lease. The stable job ID—not the attempt token—is the downstream idempotency key. The `effect` example uses a unique DB constraint, and a test kills a worker between that commit and its ACK. Fencing protects the queue row; it does not undo a payment or an email.

## Calling the API

- `POST /jobs`: `handler`, JSON `payload`, `priority` (0–9; larger first), `max_retries` (0–12 after the initial claim), `timeout_seconds`, `backoff_base`, `backoff_cap`, and optional timezone-aware `run_at`. Same caller + same idempotency key + equivalent request returns the original job; changed content returns `409`. No key means a new job on every accepted request.
- `GET /jobs/{id}`: state, attempt count/history, last error, timestamps and result. `POST /jobs/{id}/cancel` wins only while queued; losing the claim race returns `409`. Jobs owned by another caller return `404`. The operator can page exhausted jobs using `GET /queue/dead-letters?limit=50&after_id=…`.
- `POST /schedules`: e.g. `{"cron":"*/5 * * * *","job":{"handler":"echo","payload":{"source":"cron"}}}`. `DELETE /schedules/{id}` stops future occurrences, not jobs already created. After downtime each schedule creates **one** job for its latest due UTC slot and records the skipped interval. Repeats may overlap when previous work is slow.
- Allowlisted demo handlers: `echo` returns the payload; `sleep` accepts `seconds`; `fail` accepts `permanent`; `effect` writes a deduplicated record. Add trusted handlers to [the registry](src/jobqueue/handlers.py), with stable `job_id` and JSON payload as inputs. Clients cannot supply executable code.
- A transient failure uses full jitter: sample uniformly from `0` to `min(backoff_cap, backoff_base × 2^(attempt_count−1))`. A permanent failure is `failed`; exhausted retries/timeouts/crashes are `dead_lettered`. Dead letters remain inspectable and **are not automatically replayed**. Investigate downstream effects before manually submitting a replacement.

## Operating limits

- `WORKER_SLOTS` controls concurrent handlers per replica (default 4). `LEASE_SECONDS` defaults to 30, `POLL_SECONDS` to 0.25, `WORKER_SHUTDOWN_SECONDS` to 5. Each handler has a separate wall-clock timeout. SIGTERM stops new claims; unfinished attempts survive shutdown via their leases.
- `API_WRITE_POOL` / `API_READ_POOL` default to 8 / 4. `HTTP_WRITE_SLOTS` bounds concurrent intake requests before decoding; `INTAKE_CONCURRENCY` bounds admission to storage. `API_TOKENS_JSON` optionally maps additional stable owner names to distinct bearer tokens. Caller quotas (`CALLER_RATE`, `CALLER_BURST`) are per API process; horizontal scaling multiplies those quotas.
- A background sampler counts queued work, including delayed jobs. At `ADMISSION_HIGH` it closes intake; at `ADMISSION_LOW` it reopens. Stale samples fail closed. These are **sampled watermarks, not hard storage limits**. New HTTP submissions can receive `429` or `503` with `Retry-After`; retry with jitter and the same key. Reads and worker completions retain separate connection capacity. Existing recurring schedules produce bounded batches independently of HTTP admission; capacity-plan scheduled traffic too.
- `/health/live` checks the process; `/health/ready` checks the schema/DB. `GET /queue/depth` and `GET /metrics` require the admin bearer. Metrics distinguish ready/delayed/running jobs, live occupied/total slots, five-minute end-to-end p50/p95, five-minute queue-wait p95, and trailing-minute success/dead-letter rates. Rates and quantiles from PostgreSQL represent the cluster; **do not sum identical API replicas**. See [scrape configuration](monitoring/prometheus.example.yml) and [alert rules](.do/alerts.prom.yml). Loading rules and configuring a notification receiver are separate deployment steps.
- **What breaks first:** long I/O handlers exhaust slots before CPU rises; adding API replicas won't drain those jobs. A hot DB instead shows pool waits, I/O pressure, and expensive queue scans. More workers there can slow completions. High-priority floods can starve lower priorities. History and payloads grow until archived; define retention, privacy and a durable idempotency-key horizon before deleting anything. Monitor autovacuum/index bloat and backup recovery. For sustained workloads beyond measured DB capacity, partition/archive cold history before introducing a second system and its delivery boundary.

## Verification

Use a private PostgreSQL 16 instance and a role with `CREATEDB` for tests. The suite creates and drops its **own randomly named database**; it does not truncate the database in the supplied URL.

```sh
python -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt
TEST_DATABASE_URL='postgresql://test_role:password@localhost:5432/postgres' python -m pytest -q
```

The tests cover parallel claims and schedulers, ambiguous submissions, cancellation races, stale fencing, lease renewal, subprocess timeouts, dead-letter exhaustion, and a real worker `SIGKILL`. The separate [open-loop load drill](tests/load/spike.js) sends 3,000 jobs over a minute, continues baseline arrivals during recovery, and reconciles each acknowledged ID. With releases enabled, passing pushes to `main` automatically deploy their tested image to DigitalOcean. Pull requests only run CI. See the [deployment guide](docs/deployment.md) for rollback and backup restore checks.

## Alternative: DigitalOcean Kubernetes (DOKS)

**App Platform is the implemented deployment.** Kubernetes is an alternative when worker scaling or isolation needs more control. It changes *where* the processes run, not the queue's delivery guarantees; managed PostgreSQL remains the source of truth.

- **Map the components:** Run separate API and worker `Deployment`s from the same tested image digest. Expose only the API through a `Service` and TLS ingress. Run migrations as a one-off Kubernetes `Job` and wait for success before rolling out compatible API/worker pods. Keep cron materialization in the application: a Kubernetes `CronJob` per user schedule would split the scheduling state across two systems. Give pods resource requests/limits and readiness/liveness probes; allow a SIGTERM grace period for in-flight work.
- **Scale pods and nodes separately:** An HPA can scale the API on HTTP load through a metrics adapter (or CPU if representative). For workers, [KEDA's PostgreSQL scaler](https://keda.sh/docs/2.18/scalers/postgresql/) can poll the **ready** count, excluding delayed work, using a read-only credential. Size jobs-per-replica from measured completion rate and the queue-wait target. Keep at least one worker for the scheduler/reaper, allow a scale-down stabilization window, and cap replicas against the database connection budget and downstream quotas. The [DOKS cluster autoscaler](https://docs.digitalocean.com/products/kubernetes/how-to/autoscale/) adds **nodes for unschedulable pods**, not for queue depth directly; a burst may need both pod startup and node provisioning.
- **Pros:** Backlog-driven scaling catches I/O-bound spikes that CPU misses. Separate node pools can isolate slow or CPU-heavy handlers from the API. Kubernetes-native policies, telemetry and deployment tooling are valuable when a team already operates a cluster.
- **Cons:** The team now owns ingress, secrets/RBAC, scaler credentials, requests/limits, node upgrades and failed scheduling. Idle nodes and a load balancer can cost more for a small service. Bad thresholds can overload PostgreSQL faster; Kubernetes does not remove duplicate executions or improve the DB's recovery point.

**Decision rule:** Stay on App Platform while an operator-triggered worker increase meets the measured recovery target. Consider DOKS when sustained evidence shows that custom autoscaling or workload isolation is needed **and** the team can operate it. Re-run the same 3,000-job drill, including cold node startup and DB headroom, before claiming the alternative is faster or cheaper. No Kubernetes cluster or manifests are required for this demo.
