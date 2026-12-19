"""Check the same DNS identity and CA used by the Docker and native gates."""
import asyncio
import os
from pathlib import Path
import runpy
import shutil
import ssl
import subprocess

import pytest

from fake_pg import FakeBackend
from ppsqlreplication.aio import PgConnection

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def certs(tmp_path_factory):
    if not shutil.which("bash") or not shutil.which("openssl"):
        pytest.skip("needs bash and openssl")
    directory = tmp_path_factory.mktemp("tls")
    subprocess.run(["bash", "-ec", '. scripts/verify_db.sh; verify_db_make_certs "$1"',
                    "test", str(directory)], cwd=ROOT, check=True)
    assert not (directory / "ca.key").exists()
    return directory


@pytest.mark.parametrize("program", ["live_verify_async.py", "soak_async.py"])
def test_verify_settings(program, certs, monkeypatch):
    env = subprocess.check_output([
        "bash", "-ec", '. scripts/verify_db.sh; VERIFY_TLS_DIR="$1"; verify_db_client_env verify-full; '
        'printf "%s\\n" "$PPSQL_VERIFY_HOST" "$PPSQL_VERIFY_SSLMODE" "$PPSQL_VERIFY_SSLROOTCERT"',
        "test", str(certs)], cwd=ROOT, text=True).splitlines()
    for key, value in zip(("HOST", "SSLMODE", "SSLROOTCERT"), env):
        monkeypatch.setenv("PPSQL_VERIFY_" + key, value)
    settings = runpy.run_path(str(ROOT / "scripts" / program))["SETTINGS"]
    assert settings["host"] == "localhost"
    assert settings["sslmode"] == "verify-full"
    assert settings["sslrootcert"] == str(certs / "ca.crt")


def test_verify_full_cli_reaches_preflight():
    proc = subprocess.run(["bash", "scripts/pcc_native_verify.sh", "--auth", "scram",
                           "--sslmode", "verify-full", "--compile-only"], cwd=ROOT,
                          env=dict(os.environ, PPSQL_VNODE_MIN_FREE_PCT="101"), capture_output=True, text=True)
    assert proc.returncode == 3 and "before start" in proc.stderr


@pytest.mark.skipif(not hasattr(asyncio.StreamWriter, "start_tls"), reason="requires Python 3.11")
def test_verify_full_requires_name_and_trust(certs):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(certs / "server.crt", certs / "server.key")

    async def verify():
        server = FakeBackend(ssl_answer=b"S", server_ssl_context=ctx, auth_method="scram")
        await server.start()
        try:
            ca = str(certs / "ca.crt")
            for host, root in [("127.0.0.1", ca), ("localhost", "")]:
                with pytest.raises(ssl.SSLCertVerificationError):
                    await PgConnection.connect(server.dsn(host=host, sslmode="verify-full",
                                                          sslrootcert=root))
            conn = await PgConnection.connect(server.dsn(host="localhost", sslmode="verify-full",
                                                         sslrootcert=ca))
            await conn.close()
            assert server.sessions[-1].tls and server.sessions[-1].auth_ok
        finally:
            await server.stop()

    asyncio.run(asyncio.wait_for(verify(), 15))
