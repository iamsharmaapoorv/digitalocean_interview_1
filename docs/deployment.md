# Release and recover the queue

The test job is safe without cloud credentials. Only the protected deploy job can publish to DOCR or create/update an App Platform app. The manifest uses **one immutable image digest** for the public API, a private worker component, and the `PRE_DEPLOY` migration. It has no GitHub branch source or image auto-deploy subscription.

## Local release check

From the repository root, using Docker Compose v2+:

```sh
export COMPOSE_PROJECT_NAME=queuecheck API_PORT=18080
docker compose --env-file /dev/null build api
docker compose --env-file /dev/null up -d --no-build --wait --wait-timeout 90 api worker
BASE_URL=http://127.0.0.1:18080 API_TOKEN=local-api-only ADMIN_TOKEN=local-admin-only python3 scripts/smoke.py
docker compose --env-file /dev/null ps
docker compose --env-file /dev/null down
```

Port binding is loopback-only. `db` is not published. PostgreSQL 16 state survives `down` in a named volume; **do not use `down -v` on data you want to keep**. The identical non-root Python 3.12 image runs all three commands. The database is healthy before migration; neither worker nor API starts until migration succeeds.

## Approval checklist (before spending anything)

1. Select the team/project, near-DB region, billing owner, test window, budget ceiling, and cleanup owner. Get written approval for the API, **peak** worker count, pre-deploy job execution, Managed PostgreSQL 16 primary/standby and storage, DOCR, log/metrics retention, egress, and a temporary restore cluster. An existing account/token is not approval.
2. Record current quote, date and SKUs. For a cost-sensitive interview demo the [App Platform price list](https://docs.digitalocean.com/products/app-platform/details/pricing/) lists $5/month for one fixed `apps-s-1vcpu-0.5gb` API and $12/month per manually scalable `apps-s-1vcpu-1gb` worker. **Do not choose the $5 or $10 fixed SKU for workers**: neither supports increasing the replica count. With a [single-node $15 PostgreSQL](https://docs.digitalocean.com/products/databases/postgresql/details/pricing/), the illustrative floors are $32/month steady and $56/month at three workers if left running, before registry, migration, restore, monitoring, bandwidth and tax. This is not a capacity measurement or HA quote; the database connection budget may require a larger plan. App components are prorated, with billing minima. Recheck current prices before deployment and configure billing alerts; no script caps the bill.
3. In the approved region create or identify a **managed production cluster**, named database and dedicated role; do not use a dev DB. Set trusted sources/network, TLS, backups and recovery window, and ensure the app + approved migration/restore operator can connect. Check the bindable `${jobsdb.DATABASE_URL}` resolves to that database and uses TLS. Grant migration DDL and runtime DML for this application database only; splitting those roles is a production hardening follow-up. Obtain the actual usable connection limit and reserve administrative headroom. The cloud spec sets API write/read pool maxima to 4/2 and each worker pool to 2: one API plus three workers budgets 12 pooled connections **before** migration, rolling overlap, independent DB-using handlers and admin connections. Default local pools (8/4 API, ≤6 per four-slot worker) are larger; local throughput is not a cloud capacity claim. Lower limits or choose an approved larger DB if the budget does not fit.
4. Create/identify a DO Container Registry in the same team, permit the app to pull from it. Use a short-lived deploy credential scoped to the required registry push and Apps read/update operations (create only for bootstrap), plus permissions DO requires to attach the named DB. Never commit tokens, rendered specs, registry credentials or a `.env` file.
5. In GitHub create the `production` environment, restrict deployments to the `main` branch, and leave the required-reviewer list empty for this demo's **automatic releases**. Keep administrator bypass disabled. Protect writes to `main` and workflow changes: anyone able to change trusted release code can affect production. Provision secrets **on the environment only**: `DO_TOKEN`, and distinct randomly generated `API_TOKEN`, `ADMIN_TOKEN`. Set the repository variable `DEPLOY_ENABLED=true` after bootstrap checks. To pause future releases set it to `false`; that does not cancel a deployment already running.
6. Set production environment variables: `REGION` (e.g. `nyc`), `REGISTRY` (registry name only), `DB_CLUSTER` (existing managed cluster name), `DB_NAME`, `DB_USER`, `API_SIZE`, `WORKER_SIZE`, `WORKER_SLOTS`, `ADMISSION_HIGH`, `ADMISSION_LOW`. For an existing managed-by-this-template app set `APP_ID` (UUID). Only for a separately approved **first** creation, leave `APP_ID` unset and set `ALLOW_CREATE=true`; check no existing app by this name first. After the first successful creation, save the printed `APP_ID` and immediately unset `ALLOW_CREATE`, **including after a partially failed bootstrap**. Never retry bootstrap blindly.

**Existing-database configuration used by this demo:** the app spec intentionally has no `databases` component. Store the existing cluster's dedicated application-role DSN in the `production` secret `DATABASE_URL`, with `sslmode=verify-full` and `sslrootcert=/tmp/jobqueue-pg-ca.pem`. Set `PG_CA_B64` to its provider-issued base64 PEM. These two secrets replace the `${jobsdb.DATABASE_URL}` binding and the `DB_CLUSTER`, `DB_NAME`, and `DB_USER` template inputs described for attached components above. The startup command installs the CA before connecting. On first create, add the new app ID to the existing cluster's trusted sources, **preserving all existing rules**; do not open the database to the internet or create a second cluster.

## What CI actually deploys

- Every push and PR: checkout the event SHA; PostgreSQL 16 service; install pinned direct requirements and run migration + `pytest` (includes deterministic admission and real DB tests). Build the image, start a separate Compose database and smoke-test the exact image through authenticated HTTP and a real worker.
- Only a passing push to `main` with deploy enabled publishes the tested image through the `production` environment. **No manual approval** is required. The release verifies that `main` has not advanced, the downloaded image ID matches the test job's output and the revision label matches the commit. It does **not** rebuild or ask App Platform to fetch `main`. PRs and failed tests cannot deploy. Re-run the full workflow on the desired `main` head if the artifact expired.
- The deploy job pushes that image to the named DOCR repository, renders `.do/app.yaml` in memory with its registry digest and production environment settings, and submits it. The pre-deploy job runs `python -m jobqueue.migrate`. Migration failure blocks promotion. The script waits for the specific deployment ID to reach `ACTIVE` and verifies the API, worker, migration digest and replica counts. A missing deployment ID, changed/superseded rollout or timeout is not success; inspect platform activity before retrying. Record run URL, SHA, digest, app/deployment IDs and smoke result. The guarded release preserves the currently configured worker replica count.
- Enable egress/TLS only as required. The API readiness probe checks storage; liveness does not restart healthy processes merely because the DB is unavailable. The private worker has its own liveness probe, heartbeat and process supervisor. App Platform replaces failed processes; fenced leases handle interrupted attempts. After activation CI confirms the active deployment ID and runs `scripts/smoke.py` against the provider-assigned HTTPS ingress (no redirects), checking auth, metrics and one actual accepted-to-succeeded job. A smoke failure marks the job failed; it does not pretend the platform automatically rolled the release back. Avoid placing actual tokens in shell history.

**Rollback:** stop further deploys/scales, keep evidence, and redeploy a previously approved tested digest from the activity log only if its code is compatible with the *current* schema. For ordinary rollback prefer a reviewed revert on `main` through the same pipeline. Use expand/contract migrations compatible with the previous version; rolling back an image does not roll back SQL. A destructive/incompatible migration requires a separate data recovery decision. No automatic production DB rollback.

## Worker-only scaling

For an approved on-call change, set `APP_ID` and a short-lived `DO_TOKEN` in the operator environment and run `python3 scripts/deploy.py scale 3`. It reads the live app spec, changes **only** `workers[name=worker].instance_count`, reuses the already-tested digest/encrypted envs, and times the rollout. It refuses overlapping deployments and unexpected components. Do not edit the spec, deploy, or scale concurrently. Keep the API at one replica; a spec update may still roll/restart components, so verify readiness throughout. Confirm the new worker heartbeats in `/metrics`, not just the requested count. Scale back with `scale 1` only after a sustained normal backlog and an approved observation window. See [the timed drill](spike-runbook.md).

## Monitoring and backup/restore check

- Configure [the Prometheus rules](../.do/alerts.prom.yml) in an actual monitoring service and route a test notification to the on-call recipient. They are **not** installed by the app spec. Scrape `/metrics` over HTTPS every 10–15s (`job_name: jobqueue`, `authorization.type: Bearer`, `authorization.credentials_file` pointing to the secret, `cluster` label). Never put the token in a URL. Add DB alerts for connections, storage, CPU, locks and I/O using provider metrics, and App Platform deployment-failure and billing recipients in the control panel.
- A dead-letter rate >0 pages immediately. Overdue ready work without completions, no worker heartbeats, and failed scraping page after the configured persistence window. A projected drain time >300s with growing age warns on recovery risk. Use `max` for shared DB gauges, not `sum` across API replicas. Pool wait counters are API-local: use `rate(...)` per pool/replica. Investigate before scaling.
- At least quarterly and before risky migrations, verify the managed backup schedule, retention, last successful backup and available PITR timestamps in the provider. Agree on RPO/RTO **before** the exercise. Create synthetic terminal canaries (one `effect` success and one exhausted `fail` with `max_retries: 0` are useful), record their IDs; no real user payload is required. In a trusted operator environment with the pinned Python dependencies, capture checksums:

  ```sh
  # DATABASE_URL -> original DB via secret manager; do not echo it.
  python scripts/check-restore.py capture canaries.json "$SUCCESS_ID" "$DEAD_ID"
  ```

- Record UTC cutoff **after** both terminal commits and before further migrations. Restore from backup/PITR into a **new isolated** cluster, not over the primary; record request/ready times and billable size. Do not attach live traffic, schedulers or side-effecting workers to the restored DB. Set `RESTORED_DATABASE_URL` to this new TLS endpoint (verify cluster ID is different); then:

  ```sh
  python scripts/check-restore.py verify canaries.json
  ```

  The verifier checks a consistent read-only snapshot of migration checksums and the selected job rows, ordered attempts and demo-effect records. This is a sample integrity check, not proof all external effects were recovered. Also inspect queue/schedule counts and overdue work at the cutoff; rehearse a quarantined worker only with external side effects disabled. Record target vs achieved restore point, missing post-cutoff writes, elapsed restore + validation time, identity of the restored cluster, and pass/fail. Never claim zero-loss across a database disaster from the queue's commit guarantee.
- Primary cutover is a separate incident decision: fence old writers, reconcile acknowledged IDs after the restore point with upstream idempotency records, rotate bindings, validate, then enable workers. On drill completion, verify the original app binding is unchanged, destroy **only the explicitly approved restore clone**, revoke temporary credentials, and record cleanup/cost. Managed backup availability and a cloud restore have not been verified by local tests.

Local verification on 2026-12-03: PostgreSQL 16 `pg_dump -Fc` of the disposable drill DB restored via `pg_restore --exit-on-error` into a separate database. `check-restore.py verify` matched one succeeded sleep canary, its one attempt and both migration checksums. No worker was attached to the restored DB. This checks the logical restore procedure, not provider PITR/RPO/RTO.
