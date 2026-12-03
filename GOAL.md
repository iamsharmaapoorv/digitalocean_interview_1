Primary objective:
This is an interview for digitalocean Senior software engineer. Below is the question given. Study the question, add any appropriate modifications (confirm with me) and then evaluate and solve it. 

Build a prod ready REST API backed by an asyn job queue that accepts work submissions, executes them with configurable retry and timeout semnatics, and provides full job lifecycle visibility to callers.

 expectations:
1. job submission: accept a job payload and scheduling parameters (priority, max retries, timeout per attempt with backoff and jitter). Return a job ID immediately, processing must be decoupled from the http response.
2. Worker execution: workers pull jobs from the queue, execute a pluggable handler, and handle transient failures with exponential backoff and jitter. Failed past max retry jobs must move to a dead letter store.
3. status and result api: return current state (queued, runnig, succeeded, failed, dead lettered), attempt count, last error, and result payload for any job ID.
4. visbility and drain: provide a queue depth endpoint and a mechanism to drain or cancel pending jobs for operational control

5. Architecture flow diagram mapping full lifecyclefrom http submission through queue, worker pool, and result store. include retry paths and dead letter flow
6. at least once semantics: document where your design guarantees at-least-once delviery and where it doesn't. show how duplicate execution is bounded or detected. 
7. Testing: Test behaviour with every change. Eg unit tests for retry/back off logic. dlq scenario. integration tests that submits jobs, simulate worker failures, and assert final state. 
8. CI/CD : a functional github actions pipeline that runs test suite on push and deploys changes to DO cloud.
9. Documentation: README covering setup, worker config and a section on what breaks first under load. Expand on anything appropriate.

10. Deployment: Deploy to DO. demonstrate workers scaling independently of the API tier.
11. Job scheduling: add support for delayed execution (run no earlier than T) and cron style recurring jobs
12. Observability: Instrument queue depth, worker utilizaiton, job latency p50 p95 and deaed letter rate as structured metrics. 
13. Ensure recovery is automated and monitored. If a part breaks, it should come back automatically. 
14. Jobs shouldn't be lost. 
15. The LLD should be clean and explainable for the interview feedback. Evaluate wherever SOLID, YAGNI, DRY and other principles should be followed and apply them 
16. Ensure spikes are planned around. Evaluate how we will scale, and handle sudden spikes.
17. Suggest more things if any that will make this project successful. 