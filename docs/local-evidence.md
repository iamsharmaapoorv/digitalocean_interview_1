# What the demo actually demonstrated

Local Docker/OrbStack on arm64, 10 CPUs and about 7.8 GiB available to the engine. Each reference stack used one API, its own PostgreSQL 16 database, and four slots per worker. The handler slept for 250 ms with roughly 1 KiB of input. The open-loop trials overlapped on this shared host: they validate each trial's acceptance criteria, **not** a controlled cloud speedup or a production capacity guarantee.

## Burst and overload

- **One worker, reference: failed the target.** It accepted 2,997 of the 3,000 burst requests; three received `503`. All 4,797 IDs accepted across all phases reached success. Peak ready backlog was 2,262; it did not return to the baseline envelope within five minutes. Submission p95 was 27.0 ms. Quick HTTP responses alone would have hidden the failure.
- **Three workers, reference: passed.** All 3,000 burst submissions and all 4,800 submissions overall succeeded. With baseline arrivals still at 5/s, peak ready backlog was 900 and recovered in **28.4 s** after the burst. Submission p95 was 43.5 ms; the highest observed rolling queue-wait p95 was 23.3 s. Peak trailing-minute completion rate was 36.2/s; total submission-pool wait accumulated across the run was 0.324 s.
- **One → three while traffic was running: passed.** The operator trigger fired at 79 ready jobs; the first metrics observation of 12 slots was **3.26 s** after the scale request (five-second sampling, not exact boot time). All 4,800 accepted IDs succeeded. Ready depth peaked at 936 and recovered in **30.2 s**; submission p95 was 27.5 ms. The API stayed at one replica.
- **Above capacity: passed the shedding test.** At 100/s offered during the burst, with one worker and high/low thresholds 110/15, the burst produced 791 `202`s and 5,209 explicit `503`s. Another 26 requests were shed during recovery. All 2,565 accepted jobs across the trial succeeded; 755 completed between first and last rejection. Intake reopened automatically. Peak ready depth of 181 illustrates that sampled thresholds are not hard quotas.

The [drill runbook](spike-runbook.md) explains phase boundaries, thresholds and per-ID reconciliation. Raw per-run evidence is generated under the chosen `--out` directory (`events.ndjson`, `jobs.csv`, `k6-summary.json`, `result.json`). Do not publish production IDs or credentials as benchmark artifacts.

## Short sequential capacity calibration

On the same private rehearsal stack, [`scripts/calibrate.py`](../scripts/calibrate.py) queued a batch with a common future eligibility time. The trials ran one after the other with the same API. It measured from eligibility to the last durable success and verified each ID:

- 240 jobs, 250 ms handler: **12.13 successful jobs/s** with one four-slot worker; **33.42/s** with three.
- 120 jobs, 1 s handler: **10.74/s** with three workers. The faster handler's recovery budget is not portable to slower handlers.

These are short saturation samples, not indefinite sustained rates. Repeat on the intended instance sizes with actual handler costs and downstream quotas before setting admission thresholds.

## Failure rehearsal

[`scripts/interview-chaos.py`](../scripts/interview-chaos.py) passed locally using real `SIGKILL`: both API and worker containers went from zero to one automatic restart. The committed job kept its ID across API restart. The effect job recorded `lease_expired` then `success`; exactly one effect row was present. During a stopped PostgreSQL instance the API stayed live, readiness and new submissions returned `503`, and a same-key retry succeeded after restart. The original terminal job remained visible.

In a **separate local logical restore** we captured a success and a dead-letter canary, ran `pg_dump` → `pg_restore` into a distinct database, and verified both canaries, ordered attempts, and two migration checksums with `scripts/check-restore.py`. This does not establish a managed-cluster PITR recovery point or production RTO.
