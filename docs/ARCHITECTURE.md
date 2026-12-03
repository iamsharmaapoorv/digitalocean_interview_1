# How a job runs

The API accepts work; a separate worker runs it. **Managed PostgreSQL is the queue**: a job row is the handoff, so the API never needs to find a worker or wait for one.

![A Swagger user submits jobs and polls the API. The API commits jobs and reads status in managed PostgreSQL. A separate worker claims jobs and records outcomes in that same database.](architecture.svg)

[Editable diagram](architecture.excalidraw) · [Live demo walkthrough](WALKTHROUGH.md)

## What I would say

“In Swagger, I submit a job with `POST /jobs`. The API commits it to PostgreSQL, then returns `202 Accepted` with a job ID and status URL. That means *saved*, not *finished*. A worker claims the job with a time-limited lease, runs the handler, and records the outcome. When I call `GET /jobs/{id}`, the API reads the job and its attempts from PostgreSQL.”

## Where to point in the code

- **Schedule:** [`scheduler.tick()`](../src/jobqueue/scheduler.py) creates the latest due job for each UTC cron schedule and advances its next run in the same transaction. After downtime it skips older missed runs instead of replaying them all.
- **Recovery:** [`store.reap()` and `finish()`](../src/jobqueue/store.py) let another worker recover an expired lease. The job is retried if it has attempts left; otherwise it is dead-lettered. A stale worker cannot overwrite the result, but a handler may run twice, so external side effects must be idempotent.
- **Scale:** Each [worker slot](../src/jobqueue/worker.py) calls [`store.claim()`](../src/jobqueue/store.py). `FOR UPDATE SKIP LOCKED` lets another slot or worker skip a locked job and claim a different one. Adding workers increases available slots; PostgreSQL connections and write capacity remain shared limits.
