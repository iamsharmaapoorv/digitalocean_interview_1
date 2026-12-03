from fastapi.testclient import TestClient

from jobqueue import store
from jobqueue.api import create_app


def test_dead_letter_pagination_and_cluster_metrics(db):
    for _ in range(3):
        store.submit(db, "default", {"handler": "fail", "max_retries": 0})
        row = store.claim(db, "test", 30)
        assert store.finish(db, row["id"], row["token"], "transient", error="upstream unavailable")
    db.execute("INSERT INTO worker_heartbeats(worker_id,slots,busy) VALUES ('live',4,2)")
    db.execute("""INSERT INTO worker_heartbeats(worker_id,slots,busy,seen_at)
                  VALUES ('expired',100,99,now()-interval '5 minutes')""")
    auth = {"Authorization": "Bearer test-operator"}
    with TestClient(create_app()) as api:
        page = api.get("/queue/dead-letters?limit=2", headers=auth).json()
        assert len(page["items"]) == 2
        end = api.get("/queue/dead-letters", params={"after_id": page["next_after_id"], "limit": 2},
                      headers=auth).json()
        assert end["next_after_id"] is None
        assert len({r["id"] for r in page["items"] + end["items"]}) == 3
        assert api.get("/queue/dead-letters", headers={"Authorization": "Bearer test-caller"}).status_code == 403
        text = api.get("/metrics", headers=auth).text
        series = dict(line.split(" ", 1) for line in text.splitlines())
        assert float(series["jobqueue_dead_letter_rate"]) == 3 / 60
        assert float(series["jobqueue_worker_utilization"]) == 0.5
        assert float(series["jobqueue_worker_slots"]) == 4
        assert float(series['jobqueue_latency_seconds{quantile="0.5"}']) >= 0
