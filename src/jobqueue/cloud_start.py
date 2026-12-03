"""Install the managed PostgreSQL CA in each ephemeral App Platform container."""
import base64
import os
import ssl
import sys
import tempfile
import time

from psycopg import OperationalError, connect
from psycopg.conninfo import conninfo_to_dict

CA_PATH = "/tmp/jobqueue-pg-ca.pem"


def install_ca(dsn, encoded_ca, path=CA_PATH):
    settings = conninfo_to_dict(dsn)
    if settings.get("sslmode") != "verify-full" or settings.get("sslrootcert") != path:
        raise ValueError("cloud PostgreSQL requires hostname verification and the provided root CA")
    cert = base64.b64decode(encoded_ca, validate=True).decode("ascii")
    ssl.create_default_context(cadata=cert)  # Reject a malformed trust anchor before starting.
    with tempfile.NamedTemporaryFile(mode="w", dir=os.path.dirname(path), delete=False) as tmp:
        try:
            tmp.write(cert)
            tmp.flush()
            os.replace(tmp.name, path)
        finally:
            if os.path.exists(tmp.name):
                os.unlink(tmp.name)


def main():
    commands = {"api": ["uvicorn", "jobqueue.api:app", "--host", "0.0.0.0", "--port", "8080"],
                "migrate": [sys.executable, "-m", "jobqueue.migrate"],
                "worker": [sys.executable, "-m", "jobqueue.worker"]}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        raise SystemExit("expected api, migrate or worker")
    role = sys.argv[1]
    dsn = os.environ["DATABASE_URL"]
    install_ca(dsn, os.environ.pop("PG_CA_B64"))
    if role == "migrate":
        # On first create the provider assigns an app ID before its DB firewall rule exists.
        # Only retry the connectivity check; SQL migrations themselves are never retried here.
        deadline = time.monotonic() + 180
        while True:
            try:
                with connect(dsn, connect_timeout=4):
                    break
            except OperationalError:
                if time.monotonic() >= deadline:
                    raise SystemExit("managed PostgreSQL unavailable: check trusted app ID and TLS binding") from None
                time.sleep(2)
    os.execvp(commands[role][0], commands[role])


if __name__ == "__main__":
    main()
