"""Unit checks for the evidence verifier, not substitutes for the timed k6 drill."""
import importlib.util
from pathlib import Path
from types import SimpleNamespace


def module():
    spec = importlib.util.spec_from_file_location("drill", Path(__file__).resolve().parents[2] / "scripts/run-drill.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fixture():
    args = SimpleNamespace(mode="reference", baseline_cap=25, p95_ms=500, initial_slots=4, target_slots=12, seconds=.25)
    posts = [{"kind": "submit", "seq": i, "id": f"{phase}-{i}", "phase": phase, "status": 202, "valid": True}
             for phase, n in [("warm", 300), ("burst", 3000), ("recover", 1500)] for i in range(n)]
    jobs = {p["id"]: ("succeeded", None) for p in posts}
    samples = [{"kind": "sample", "t": t, "unix_ms": 1000*t, "valid": True,
                "depth": {"ready": 0 if t < 60 or t >= 222 else 1},
                "metrics": {"jobqueue_worker_slots": "4" if t < 65 else "12"}}
               for t in range(420)]
    k6 = {"metrics": {name: {"p(95)": 10} for name in
                      ("http_req_duration{name:submit}", "http_req_waiting{name:submit}")}}
    return args, posts, samples, jobs, k6


def test_positive_gate_and_injection_timing():
    args, posts, samples, jobs, k6 = fixture()
    report = module().assess(args, posts + samples, jobs, k6, 0)
    assert report["passed"] and report["recovered_after_burst_seconds"] == 102
    assert report["first_target_slots_elapsed_s"] == 65


def test_late_drain_and_missing_ack_cannot_pass():
    args, posts, samples, jobs, k6 = fixture()
    for s in samples[120:]:
        s["depth"]["ready"] = 1
    samples.append(dict(samples[-1], t=421, depth={"ready": 0}))
    del jobs[posts[-1]["id"]]
    report = module().assess(args, posts + samples, jobs, k6, 0)
    assert not report["passed"] and report["recovered_after_burst_seconds"] is None
    assert "missing or duplicate accepted IDs" in report["failures"]


def test_direct_tagged_summary_percentile_is_required():
    args, posts, samples, jobs, k6 = fixture()
    del k6["metrics"]["http_req_waiting{name:submit}"]
    report = module().assess(args, posts + samples, jobs, k6, 0)
    assert not report["passed"]
