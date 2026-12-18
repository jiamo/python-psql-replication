# 2026-12-18 — PROTO-P2-CPYTHON-TLS

## What changed

`ppsqlreplication/aio.py`:

- `sslmode` follows libpq: `disable` sends no SSLRequest; `prefer` (the
  default) upgrades on `S` and continues in plaintext on `N`; `require`,
  `verify-ca` and `verify-full` fail on `N` with
  `ConnectionError("server does not support SSL, but sslmode=...")`.
- The upgrade uses `StreamWriter.start_tls` (CPython 3.11+). Without it the
  connection raises `NotImplementedError` naming `start_tls`.
- `prefer`/`require` encrypt without certificate verification (as libpq);
  `verify-ca` verifies against `sslrootcert`; `verify-full` also checks the
  host name. An explicit `ssl_context` overrides these defaults.
- Bytes already buffered after the server's `S` are refused with
  `ProtocolError` before the handshake (the CVE-2021-23222 class of
  injection).
- `ssl` is imported only when TLS is negotiated.

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python -m pytest -q tests/test_aio.py` | 35 passed in 1.04s (5 repeated runs, all 35 passed) |

TLS tests in that file (none skipped on this machine, Python 3.14.7, a
throwaway self-signed certificate made with the `openssl` CLI):
`test_sslmode_disable_never_sends_ssl_request`,
`test_sslmode_prefer_falls_back_to_plaintext_on_n`,
`test_sslmode_require_fails_on_n[require|verify-ca|verify-full]`,
`test_tls_upgrade_then_scram_and_stream[prefer|require]` (TLS, then SCRAM,
then a streamed event), `test_verify_full_checks_certificate` (127.0.0.1
against CN=localhost fails verify-full, passes verify-ca),
`test_unencrypted_bytes_after_s_are_refused`,
`test_tls_without_start_tls_reports_clear_error`.

The live TLS run against PostgreSQL belongs to LIVE-P1-ASYNC-DOCKER-VERIFY.
