# Present the durable queue in 12 minutes

For the short version, start with the [architecture picture](ARCHITECTURE.md) and the [five-minute live demo](WALKTHROUGH.md). The notes below are for deeper questions.

**Opening line:** “I’ll show what a `202` promises, what happens when the same work is delivered twice, and how I know whether to add workers or stop accepting work.”

## Before the interview

Use a private demo stack. This walkthrough deliberately creates a dead letter; don't run it against a shared production queue. Start Compose with the [README instructions](../README.md#run-locally). Prepare two terminals in the repo root. In the first:

```sh
export BASE_URL=http://127.0.0.1:8080
export API_TOKEN=local-api-only ADMIN_TOKEN=local-admin-only
python3 scripts/interview-demo.py --pause
```

Use injected secrets and HTTPS for a deployed demo; **never display the parent `.env`**. Open the [lifecycle diagram](../README.md#lifecycle), [store](../src/jobqueue/store.py), [crash test](../tests/test_worker_process.py), and the [spike runbook](spike-runbook.md) in advance. Run the seven-minute load test **before** the presentation. Keep its `result.json` handy, including failed thresholds. If the cloud is unavailable, the same image and the same PostgreSQL semantics work locally; introduce that as a local run.

**Fastest live opener:** In `/docs`, authorize **CallerToken**, then open `POST /jobs` → **Try it out** → **Execute**. Leave the optional idempotency key blank. The prefilled “Echo a message” body needs no edits. Copy the `id` from the `202` into `GET /jobs/{job_id}`; once `state` is `succeeded`, `result.message` reads “Hello from DigitalOcean”. `POST /schedules` also has a ready-to-run example: it returns `201` with the next UTC run. Use the returned schedule ID in `DELETE /schedules/{schedule_id}` to stop future runs after the demo.

For the scaling comparison, open the [one-worker report](../tests/load/evidence/local-one-worker.json) before the [three-worker report](../tests/load/evidence/local-three-workers.json). Both accepted all 4,800 jobs; only three workers met the recovery deadline (22 seconds). These trials ran sequentially on local Docker, not DigitalOcean. For the failure scenarios, use the [crash and restore rehearsal notes](local-evidence.md#failure-rehearsal).

## What to say and show

**0:00–2:00 · The acceptance boundary.** Start on the diagram, not a directory listing. “The job row is the queue item. There is no second write to publish it.” Press Enter for step 1. Point to the `202` and status URL, the repeated ID for the same key, and the `409` for a changed priority. The final result is from another process. Open `submit` in [api.py](../src/jobqueue/api.py): the DB context exits before returning the ID. Open `submit` in [store.py](../src/jobqueue/store.py): the database, not an in-memory cache, enforces uniqueness per caller.

**2:00–4:00 · Who can run the work?** Press Enter for step 2. A job an hour in the future appears in `delayed`; cancellation leaves a visible record with zero claims. In `store.claim`, point to the due-time filter, priority/FIFO order and `FOR UPDATE SKIP LOCKED`. “The lock lasts for the claim transaction, not the handler. Two workers can make progress on different jobs.” In [worker.py](../src/jobqueue/worker.py), trace `_slot` → `_run_attempt`; [runner.py](../src/jobqueue/runner.py) runs a trusted handler in a killable child process.

**4:00–6:00 · Failure is part of the API.** Press Enter for step 3. Predict **two** attempts before showing the result: the initial claim plus one retry. Point out the last error and both attempt outcomes. Explain `failed` (permanent input/handler error) versus `dead_lettered` (retry budget exhausted). Ask where a job goes if the process dies without reporting either outcome; then show the lease-expiry path.

**6:00–8:00 · The crash that matters.** Open `test_sigkill_after_durable_effect_redelivers_exactly_one_local_effect` in [test_worker_process.py](../tests/test_worker_process.py). Walk through four events: the handler commits an effect; the test kills its worker; an expired token cannot complete the job; the replacement succeeds with the same job ID. There are two claims but one effect **because this handler deduplicates it**. To run it live, use the [test environment](../README.md#verification) in terminal two:

```sh
python -m pytest -q tests/test_worker_process.py::test_sigkill_after_durable_effect_redelivers_exactly_one_local_effect
```

**8:00–10:00 · The spike.** Show `expected_arrivals`, `responses.burst`, `final_states`, `peak_ready`, `recovered_after_burst_seconds`, and `submit_p95_ms` from a saved report. “An HTTP latency graph can look excellent while thousands of jobs wait. I measure acceptance and completion separately.” If 5 jobs/s complete during a 50/s, 60s burst, 2,700 accumulate. Clearing them in 300s while 5/s continue requires 14 completions/s. **That arithmetic is a target, not a benchmark.** State the handler, worker count, host and actual results before drawing conclusions. A shared-host benchmark is not a DigitalOcean capacity quote.

**10:00–12:00 · Production decisions and close.** Show [the app spec](../.do/app.yaml): one tested image digest, separate API and worker counts, migration before rollout. Show [the CI gate](../.github/workflows/ci.yml) and [monitoring rules](../.do/alerts.prom.yml). “I chose App Platform to keep the interview about queue correctness. I would move to Kubernetes when I need queue-driven scaling or workload isolation badly enough to operate it.” Close with the boundary you would measure next: DB connections and I/O under mixed short/long jobs, not just synthetic throughput.

## Likely follow-ups, in interview language

- **“Why not Celery/Redis or a managed broker?”** PostgreSQL makes submission, durable state, retry timing and results transactional. A separate broker brings routing and throughput options, but then I must solve the publish/state gap, usually with an outbox and idempotent consumers. I'd switch after measuring PostgreSQL as the limiting resource, or when routing/fan-out becomes a requirement.
- **“Can a job be lost? Is this exactly once?”** A committed job is retained through worker failures, assuming durable DB storage. At-least-once redelivery is not an unlimited guarantee: cancellation, retry exhaustion, or DB disaster change the outcome. A claim can crash before handler entry. The queue fences stale writes, but it can't roll back an external side effect. For a payment I pass the job ID as the provider's idempotency key and reconcile ambiguous results before any manual replay.
- **“What if the HTTP connection drops after commit?”** Retry the same request with the same key. The unique constraint returns the original job, even from a different API replica. Without a key, two submissions can legitimately create two jobs.
- **“Why not just use a timeout on a thread?”** Timing out the caller doesn't stop a blocking handler. Here the supervisor can terminate a child process. That still cannot retract an outbound request already sent. Lease/token checks handle ownership separately from the wall-clock timeout.
- **“Will high-priority work always win? Can other jobs starve?”** The worker takes the highest-priority **eligible, unlocked** row; it doesn't preempt a running job or guarantee global execution order. Constant high-priority arrivals can starve the rest. If that becomes an SLO issue, introduce aging or reserved capacity and test both classes under load.
- **“How do two schedulers avoid duplicate cron runs?”** They lock due schedule rows and insert the occurrence and advance the cursor in one transaction. A unique `(schedule_id, scheduled_for)` is a second guard. After downtime they coalesce missed slots into one UTC occurrence instead of replaying a backlog. Show [scheduler.py](../src/jobqueue/scheduler.py).
- **“Which tier do you scale when depth rises?”** First check oldest ready age, completion versus arrival rate, occupied slots and DB waits. Add workers for busy slots with DB/downstream headroom. Add API replicas for saturated HTTP handling. If PostgreSQL is saturated, adding workers can make things worse: limit intake with `503`/`Retry-After`, preserve completion capacity and tune the DB. `429` is a caller quota, not a DB failure.
- **“What happens when you scale down during a long job?”** SIGTERM stops new claims and gives running work a grace period. Unfinished work remains leased until the reaper retries or dead-letters it. The orchestrator restarts a process; it doesn't by itself recover a job. Keep at least one worker so scheduling and reaping continue.
- **“What would you change before a multi-tenant production launch?”** Define a retention/idempotency horizon and RPO/RTO, test an isolated restore, separate runtime/migration DB roles, provision HA, enforce shared quotas if per-replica budgets are insufficient, and route alerts to a real on-call receiver. These are explicit operating decisions, not properties that passing unit tests confer.

**If you only get five minutes:** show the first `202`, the duplicate POST, and the commit-before-ACK crash test. Finish with one measured scaling result and one limitation. Those four details explain the design better than scrolling through every file.

## Scenario deck: choose a path when the interviewer says “what if?”

### Sunny day — prove the promises before breaking anything

1. **Submit and retrieve.** Use step 1 of `scripts/interview-demo.py --pause`. Say what the result will be before polling: one stable ID, one attempt, echoed payload. `202` means durable acceptance, not handler success.
2. **Schedule and control.** Step 2 shows delayed work and pending-only cancellation. For actual scheduled execution, use `test_priority_fifo_delays_and_depth`, `test_schedule_is_utc_independent_of_database_session_timezone`, and `test_competing_schedulers_coalesce_years_into_one_precise_range` in [the storage tests](../tests/test_store.py). Show `scheduled_for`, `skipped_from`, and the advanced schedule cursor; don't wait for the real clock during the interview.
3. **Independent processing.** Keep the API replica count unchanged; show worker slots before and after the increase. Use a saved completed reference drill, not a single screenshot of an empty queue. Verify all **acknowledged IDs**, not just the count of successful POSTs.

### Rainy day — three real failures you can inject live

Run this **from the repository root in a second terminal**:

```sh
python3 scripts/interview-chaos.py --pause
```

It builds a uniquely named local Compose project and uses a free loopback port. It never uses cloud credentials. At each prompt **you press Enter to kill the process or stop the DB**. The first two faults send actual `SIGKILL` to the application process inside the container (not a graceful shutdown and not a mock). The script compares Docker restart counters before/after. It removes only its own stack and data at the end. Use `--pause` to narrate, or omit it to rehearse unattended. Never kill a process in a shared deployment for this demo.

- **A · API dies just after `202`.** Predict: briefly no HTTP response; the already-committed job remains available to workers. The script kills the API, waits for automatic restart and readiness, replays the *same* key, and verifies the *same* ID and a successful result. If the connection died before the caller saw `202`, the caller cannot tell which side of commit it was on—retry with the same key. Don't claim a single API replica provides zero downtime.
- **B · Worker dies after committing a side effect.** The script deliberately waits for a row in `demo_effects` while the first handler is paused before ACK. Kill the worker now. Predict: the job stays `running` until its lease expires; restart alone is not enough. The replacement reaps and reclaims it. Check the printed `['lease_expired', 'success']` and **one** durable effect. The stable job ID deduplicates the effect; the token fences the attempt. The demo lease is three seconds; the normal default is thirty. A crash on the last allowed claim instead produces a dead letter.
- **C · PostgreSQL disappears.** The script *intentionally stops* the DB container. API liveness still returns `200`, readiness returns `503`, and a fresh submission gets no ID. It starts the same DB volume again; API and worker reconnect automatically, intake reopens and the same-key retry succeeds. A prior completed job is still readable. Say explicitly: “I restored connectivity to intact storage. This is **not** a backup restore and it is not failover evidence.”
- **Transient, permanent, and hard-timeout failures.** Normal demo step 3 produces a dead letter with two transient attempts. Contrast with `{"handler":"fail","payload":{"permanent":true}}` (one claim, `failed`) and `{"handler":"sleep","payload":{"seconds":20},"timeout_seconds":0.2,"max_retries":0}` (subprocess killed, one timeout, `dead_lettered`). The [real-worker tests](../tests/test_worker_process.py) exercise all three. Inspect `/queue/dead-letters` with the operator credential; do not blindly replay a job that may already have produced an external effect.
- **Overload rather than a crash.** Use the [above-limit drill](spike-runbook.md): show a `503` with `Retry-After`, accepted jobs finishing during the rejection window, and later admissions after depth falls below low water. `429` means caller quota. Scaling workers helps only if DB and downstream capacity are available.

### Corner cases — keep the proof one click away

- **Two POSTs race with one key:** same caller and equivalent spec → one ID; different spec → `409`; different owners can use the same key. Show `test_ingestion_race_semantic_keys_and_owner_scope`. Unauthenticated requests are `401`; a caller cannot enumerate another caller's job or read operator metrics.
- **Cancel at the instant a worker claims:** either cancellation wins with zero attempts, or claim wins and cancel returns `409`. No “cancelled” result while an unfenced handler continues. Show `test_cancel_claim_race_agrees_with_durable_state`.
- **Old worker finishes after timeout/lease expiry:** a late result cannot overwrite the next attempt even if the reaper hasn't run yet. Show `test_expired_leases_fenced_even_before_reaper_and_after_reclaim`. A DB write fence does not fence another company's HTTP endpoint.
- **Two schedulers after extended downtime:** exactly one latest due occurrence per schedule; earlier missed slots are recorded, not silently replayed en masse. Disabling a schedule does not delete jobs already accepted. A higher-priority job in the future does not jump ahead of due work.
- **Bad inputs and exhausted budgets:** unknown handler, invalid cron, naive timestamp or invalid backoff → `422`; oversized body → `413`. `max_retries: 0` still permits the **first** claim. Timeouts count toward the budget just like transient failures.
- **Planned scale-down vs. crash:** on SIGTERM the worker stops claiming and gives active work a bounded grace period. A hard kill has no grace; both paths rely on durable leases for unfinished work. Show `test_sigterm_drains_active_job_without_claiming_another`.

### Disaster — storage is lost, not merely offline

**Interviewer:** “What if the entire DB is lost?” **Answer:** “There is no second authoritative queue. Process restarts cannot restore it. I need a known-good backup or point-in-time restore and a business decision about the recovery point.”

1. Stop intake and prevent old workers **and schedulers** from writing or generating side effects. Preserve incident timestamps and the client-side acceptance ledger. Never run two writable primaries.
2. Restore to a **separate, quarantined** cluster at the chosen UTC cutoff. Keep its workers off. Follow [the recovery runbook](deployment.md#monitoring-and-backuprestore-check) to compare known terminal IDs, attempt histories, effects and migration checksums with `scripts/check-restore.py`. Record actual restore time (RTO) and the missing-write window (RPO).
3. Reconcile IDs acknowledged after the cutoff with upstream records. For payments/email-like effects also reconcile against the downstream system: a restored DB can forget an effect that really happened. Do not promise `0` data loss or blindly reset all `running` jobs to queued.
4. After verification, fence the former primary, switch the DB binding, start limited worker capacity and observe overdue work, lease recovery, DLQ and queue age. Enable admission gradually. If asked for evidence, distinguish the **local `pg_dump` → isolated `pg_restore` canary check** from a provider PITR exercise; only claim the latter when an actual cloud restore has been observed.
