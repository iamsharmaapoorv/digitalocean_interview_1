CREATE TABLE schedules (
    id uuid PRIMARY KEY,
    owner text NOT NULL,
    cron text NOT NULL,
    spec jsonb NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    next_run_at timestamptz NOT NULL,
    last_scheduled_for timestamptz,
    last_skipped_from timestamptz,
    disabled_at timestamptz
);
CREATE INDEX schedules_due ON schedules (next_run_at, id) WHERE enabled;

CREATE TABLE jobs (
    id uuid PRIMARY KEY,
    owner text NOT NULL,
    idempotency_key text,
    handler text NOT NULL,
    payload jsonb NOT NULL,
    priority integer NOT NULL,
    max_retries integer NOT NULL CHECK (max_retries >= 0),
    timeout_seconds double precision NOT NULL
        CHECK (timeout_seconds > 0 AND timeout_seconds < 'Infinity'::float8),
    backoff_base double precision NOT NULL
        CHECK (backoff_base >= 0 AND backoff_base < 'Infinity'::float8),
    backoff_cap double precision NOT NULL
        CHECK (backoff_cap >= 0 AND backoff_cap < 'Infinity'::float8),
    -- Immutable caller policy for key comparisons; run_at changes on retry.
    requested_run_at timestamptz,
    run_at timestamptz NOT NULL,
    state text NOT NULL DEFAULT 'queued' CHECK
        (state IN ('queued', 'running', 'succeeded', 'failed', 'dead_lettered', 'cancelled')),
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    started_at timestamptz,
    finished_at timestamptz,
    result jsonb,
    last_error text,
    worker_id text,
    lease_token uuid,
    lease_expires_at timestamptz,
    schedule_id uuid REFERENCES schedules(id),
    scheduled_for timestamptz,
    -- For catch-up jobs, [skipped_from, scheduled_for) precisely identifies
    -- all skipped occurrences of this immutable cron, without enumerating them.
    skipped_from timestamptz,
    UNIQUE (owner, idempotency_key),
    UNIQUE (schedule_id, scheduled_for),
    CHECK ((schedule_id IS NULL) = (scheduled_for IS NULL)),
    CHECK (skipped_from IS NULL OR (schedule_id IS NOT NULL AND skipped_from < scheduled_for)),
    CHECK ((state = 'running') = (lease_token IS NOT NULL)),
    CHECK ((state = 'running') = (worker_id IS NOT NULL)),
    CHECK ((state = 'running') = (lease_expires_at IS NOT NULL)),
    CHECK ((state NOT IN ('running', 'queued')) = (finished_at IS NOT NULL))
);
CREATE INDEX jobs_claim ON jobs (priority DESC, created_at, id) WHERE state = 'queued';
CREATE INDEX jobs_due ON jobs (run_at) WHERE state = 'queued';
CREATE INDEX jobs_expired ON jobs (lease_expires_at, id) WHERE state = 'running';
CREATE INDEX jobs_finished ON jobs (finished_at, state) WHERE finished_at IS NOT NULL;
CREATE INDEX jobs_created ON jobs (created_at);

CREATE TABLE job_attempts (
    job_id uuid NOT NULL REFERENCES jobs(id),
    attempt_no integer NOT NULL CHECK (attempt_no > 0),
    token uuid NOT NULL,
    worker_id text NOT NULL,
    ready_at timestamptz NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    outcome text NOT NULL DEFAULT 'running' CHECK
        (outcome IN ('running', 'success', 'transient', 'permanent', 'timeout', 'lease_expired')),
    error text,
    retry_at timestamptz,
    PRIMARY KEY (job_id, attempt_no),
    CHECK ((outcome = 'running') = (finished_at IS NULL))
);
CREATE INDEX job_attempts_started ON job_attempts (started_at);

CREATE TABLE worker_heartbeats (
    worker_id text PRIMARY KEY,
    slots integer NOT NULL CHECK (slots >= 0),
    busy integer NOT NULL CHECK (busy >= 0 AND busy <= slots),
    seen_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE demo_effects (
    job_id uuid PRIMARY KEY REFERENCES jobs(id),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
