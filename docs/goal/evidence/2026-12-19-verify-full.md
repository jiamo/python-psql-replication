# PostgreSQL verify-full test identity

On macOS arm64, both verification wrappers select localhost and a temporary
CA for verify-full. The leaf has a DNS SAN only. The client and soak settings
carry the PEM path. The Docker service binds to loopback and the EXIT trap
removes the per-run container, anonymous volume and certificate directory.

- `.venv/bin/python -m pytest -q tests/test_verify_tls.py` passed 4 cases,
  including rejected IP identity and untrusted chain, then SCRAM on localhost.
  The combined run with test_aio.py and test_pcc_native_verify_guard.py passed 43.
- `bash scripts/live_verify.sh` passed on CPython 3.14.7 and Docker PostgreSQL
  15.20 + wal2json. The plaintext, require and verify-full SCRAM runs streamed
  insert/update/delete. For verify-full the ordinary session reported tls=on,
  replication reported tls=true and both LSNs were 161E0E0. No test container
  remained. Native verification belongs to PCC-P2-NATIVE-TLS.
