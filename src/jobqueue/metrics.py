"""Shared DB measurements are gauges, identical across API replicas. Never sum them."""
from . import store


def exposition(conn, state):
    depth = store.depth(conn)
    window = conn.execute("""
        SELECT count(*) FILTER (WHERE state='succeeded') / 60.0 AS successes,
               count(*) FILTER (WHERE state='dead_lettered') / 60.0 AS dead
        FROM jobs WHERE finished_at >= statement_timestamp() - interval '60 seconds'
    """).fetchone()
    latency = conn.execute("""
        SELECT percentile_cont(ARRAY[0.5, 0.95]) WITHIN GROUP
               (ORDER BY extract(epoch FROM finished_at-created_at)) AS values
        FROM jobs WHERE finished_at >= statement_timestamp() - interval '5 minutes'
        AND state <> 'cancelled'
    """).fetchone()["values"] or [float("nan")] * 2
    waits = conn.execute("""
        SELECT percentile_cont(0.95) WITHIN GROUP
               (ORDER BY greatest(0,extract(epoch FROM started_at-ready_at))) AS p95
        FROM job_attempts WHERE started_at >= statement_timestamp() - interval '5 minutes'
    """).fetchone()
    workers = conn.execute("""
        SELECT coalesce(sum(slots),0) AS slots, coalesce(sum(busy),0) AS busy
        FROM worker_heartbeats WHERE seen_at > statement_timestamp() - interval '30 seconds'
    """).fetchone()
    arrivals = conn.execute("""
        SELECT count(*) / 60.0 AS rate FROM jobs
        WHERE created_at >= statement_timestamp() - interval '60 seconds'
          AND coalesce(requested_run_at, created_at) <= statement_timestamp()
    """).fetchone()["rate"]
    net = float(window["successes"]) - float(arrivals)
    recovery = (depth["ready"] / net if net > 0 else "+Inf") if depth["ready"] else 0
    output = []

    def metric(name, value, labels=""):
        output.append(f"jobqueue_{name}{labels} {value}")

    for queue in ("ready", "delayed", "running"):
        metric("depth", depth[queue], f'{{state="{queue}"}}')
    metric("oldest_ready_seconds", depth["oldest_ready_seconds"] or 0)
    metric("worker_slots", workers["slots"])
    metric("worker_busy", workers["busy"])
    metric("worker_utilization", workers["busy"] / workers["slots"] if workers["slots"] else 0)
    metric("completion_rate", window["successes"])
    metric("dead_letter_rate", window["dead"])
    metric("arrival_rate", arrivals)
    metric("projected_drain_seconds", recovery)
    for q, value in zip(("0.5", "0.95"), latency):
        metric("latency_seconds", value if value is not None and value == value else "NaN", f'{{quantile="{q}"}}')
    metric("queue_wait_seconds", waits["p95"] if waits["p95"] is not None else "NaN", '{quantile="0.95"}')
    metric("admission_closed", int(state.gate.closed))
    for status, value in state.gate.rejections.items():
        metric("admission_rejections_total", value, f'{{status="{status}"}}')
    for pool in (state.writes, state.reads):
        stats = pool.get_stats()
        metric("pool_wait_seconds_total", stats.get("requests_wait_ms", 0) / 1000, f'{{pool="{pool.name}"}}')
    return "\n".join(output) + "\n"
