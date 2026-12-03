"""Offline CI assertion: pre-deploy migration, one API, private workers, no mutable code sources."""
import os

from deploy import render, verify_shape


def main():
    # Dummy values only; no secrets, cloud metadata or client calls.
    for k in ("REGION", "DATABASE_URL", "PG_CA_B64", "REGISTRY", "REPOSITORY", "API_SIZE", "WORKER_SIZE"):
        os.environ[k] = "test-only"
    os.environ.update(API_TOKEN="dummy:caller", ADMIN_TOKEN="dummy:#admin", WORKER_SLOTS="4",
                      ADMISSION_HIGH="6000", ADMISSION_LOW="4000")
    digest = "sha256:" + "ab" * 32
    app = render(digest, 3)
    verify_shape(app, digest, 3)
    for part in (app["services"][0], app["workers"][0], app["jobs"][0]):
        assert not {"git", "github", "gitlab", "bitbucket"} & part.keys()
        assert not ({"tag", "deploy_on_push"} & part["image"].keys()) and part["image"]["registry_type"] == "DOCR"
    api_env = {e["key"]: e for e in app["services"][0]["envs"]}
    for k in ("API_TOKEN", "ADMIN_TOKEN"):
        assert api_env[k]["type"] == "SECRET" and api_env[k]["value"] == os.environ[k]
        assert all(e["key"] != k for e in app["envs"])
    assert "databases" not in app, "a release must not request another managed database"
    for var in app["envs"]:
        assert var["type"] == "SECRET" and var["value"] == os.environ[var["key"]]
    assert {v["key"] for v in app["envs"]} == {"DATABASE_URL", "PG_CA_B64"}
    for kind, role in (("services", "api"), ("workers", "worker"), ("jobs", "migrate")):
        assert app[kind][0]["run_command"] == f"python -m jobqueue.cloud_start {role}"
    assert app["ingress"]["rules"] == [{"component": {"name": "api"}, "match": {"path": {"prefix": "/"}}}]
    print("Release template passed offline checks.")


if __name__ == "__main__":
    main()
