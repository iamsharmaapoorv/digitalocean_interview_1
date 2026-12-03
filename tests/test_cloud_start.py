import base64
import ssl
import subprocess

import pytest

from jobqueue.cloud_start import install_ca


def test_installs_a_real_ca_with_private_permissions(tmp_path):
    ca = tmp_path / "ca.pem"
    subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048",
                    "-subj", "/CN=queue-test-only", "-days", "1",
                    "-keyout", str(tmp_path / "temporary.key"), "-out", str(tmp_path / "public.pem")],
                   check=True, capture_output=True)
    cert = (tmp_path / "public.pem").read_bytes()
    install_ca(f"sslmode=verify-full sslrootcert={ca}", base64.b64encode(cert), str(ca))
    assert ca.read_bytes() == cert and ca.stat().st_mode & 0o777 == 0o600


def test_rejects_weakened_tls_or_corrupt_cert(tmp_path):
    ca = str(tmp_path / "test.pem")
    with pytest.raises(ValueError):
        install_ca("sslmode=require", "", ca)
    with pytest.raises(ssl.SSLError):
        install_ca(f"sslmode=verify-full sslrootcert={ca}", base64.b64encode(b"not PEM"), ca)
