# Present the live app in five minutes

Open [the architecture picture](ARCHITECTURE.md). Say: **“The API takes the order, PostgreSQL remembers it, and the worker does it. Getting a job ID is like getting a receipt: it means the order was saved, not that it’s finished.”**

## Live queue demo: one job, 50 jobs, a delayed job, and a 5,000-job burst

On the prepared interview Mac, run:

```sh
cd /Users/s-coding-interview/apoorv/digitalocean_interview_1
python3 scripts/queue-demo.py --burst 5000 --pause
```

Press Enter at each prompt. The demo uses this project's DigitalOcean API and the stored credentials; it does not print tokens.

1. **One job:** submit an echo and read its actual state by ID. `queued` or `running` is a valid first result; `succeeded` means the worker finished.
2. **50 jobs:** submit 50 different jobs. The demo looks up **every acknowledged ID**, prints the individual results, then counts how many are in each state.
3. **Delayed job:** submit an echo due five minutes from now. Show its `run_at`, `queued` state and zero attempts before it is due.
4. **5,000 jobs:** show depth, submit the burst, show exactly how many submissions were acknowledged, then read depth again. Depth is **what is waiting now**, not total submissions: the worker keeps processing during the burst. A busy service may ask the client to retry. The demo reuses the same key on retry to avoid duplicate jobs.
5. **DLQ:** show the first 20 dead letters and a cursor if there are more. An empty `items` list is a valid result; successful echoes are not supposed to end up here.

**Refresh without submitting again:**

```sh
python3 scripts/queue-demo.py --status   # latest run: the single, all 50, and delayed job
python3 scripts/queue-demo.py --depth    # current queue depth
python3 scripts/queue-demo.py --dlq      # current dead-letter page
```

Each run saves its IDs under `artifacts/queue-demo/` and prints its exact refresh command. For a small rehearsal omit `--burst 5000`; do not rerun the write command just to refresh. On another machine supply `API_TOKEN` and `ADMIN_TOKEN` privately. For local Compose, specify `--base-url http://127.0.0.1:8080` and use local tokens. An old `BASE_URL` shell setting does not redirect the cloud demo.

## Run the cloud demo

On the prepared interview Mac, run this from a terminal. It uses the real DigitalOcean app. You don’t need Docker, an open token file, or a token on screen.

```sh
cd /Users/s-coding-interview/apoorv/digitalocean_interview_1
python3 artifacts/interview-cloud-setup/demo_access.py present https://durable-job-api-86wpw.ondigitalocean.app
```

Press **Enter** at each prompt. The script fills in jobs, IDs, and credentials for you.

1. **Send a job.** Say: “`202` means saved. `succeeded` means finished.” Look for the echoed message. The script sends the request twice with the same optional key and gets the same ID: a caller can safely retry if it loses the first response.
2. **Cancel a job before it starts.** Say: “I asked it to run in an hour, then changed my mind.” Look for `cancelled` and `attempt_count: 0`.
3. **Make a job fail on purpose.** Say: “It tried twice, then stopped so it wouldn’t retry forever.” Look for `dead_lettered` and two `transient` outcomes. That failure is the expected result.
4. **Create a schedule.** Say: “This tells the system to run an echo job every five minutes, UTC.” Look for `201` and `next_run_at`. The script disables its own schedule immediately (`204`); you don’t have to wait five minutes or clean anything up.

From a different checkout, the portable command is `python3 scripts/interview-demo.py --pause` with `BASE_URL`, `API_TOKEN`, and `ADMIN_TOKEN` supplied privately. The laptop helper is intentionally not in Git.

## If they want to see the browser

Open the [live schedule form in a fresh tab](https://durable-job-api-86wpw.ondigitalocean.app/docs?demo=2#/default/schedule_schedules_post). On the interview Mac, `python3 artifacts/interview-cloud-setup/demo_access.py copy-token caller` copies the token without printing it. In **Authorize**, paste it into **CallerToken**. **OperatorToken** is only for queue inspection and metrics. Click **Try it out → Execute**. The prefilled body should look like this:

```json
{"cron":"*/5 * * * *","job":{"handler":"echo","payload":{"source":"cron"}}}
```

`201` and `next_run_at` mean the schedule was saved. To stop it, use the returned `id` in **DELETE /schedules/{schedule_id}**. For a single job, use **POST /jobs** instead. Leave the optional idempotency key blank.

**A real cloud run you can show:** the five-minute schedule fired at **07:55 UTC on December 3, 2026**. In [GET /jobs/{job_id}](https://durable-job-api-86wpw.ondigitalocean.app/docs#/default/status_jobs__job_id__get), use `89025f55-ca40-4b85-af3b-e1a822dabdef` with the demo caller credential. The worker recorded `succeeded` and `{"source":"cron"}`. The test schedule was then disabled.

## Three questions you can answer

- **“What if the API dies after it hands back the receipt?”** The job is already in PostgreSQL. The worker can keep going. After the API restarts, look up the same ID.
- **“What if the worker dies halfway through?”** Its claim is temporary. When it expires, another worker can retry if attempts remain. That’s why a job that charges money must also protect against charging twice.
- **“What happens in a spike or a database disaster?”** A spike means more jobs waiting: add workers if the database has capacity, and slow intake before the backlog gets too large. Losing the database is different from losing a worker: stop writes, restore a backup, and check which jobs may need reconciliation. Don’t take down the live interview app to demonstrate that.

If asked for proof, open the [local crash and restore rehearsal](local-evidence.md#failure-rehearsal) or the [detailed interview notes](interview-walkthrough.md). Those local drills are not claims about a cloud failover.
