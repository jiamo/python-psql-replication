# 2026-12-18 — PROTO-P1-SANS-IO-CORE

## What changed

- `ppsqlreplication/pgwire.py` (new): sans-I/O PostgreSQL v3.0 protocol core.
  - Frontend encoders: StartupMessage, SSLRequest, Query, PasswordMessage,
    SASLInitialResponse/SASLResponse, CopyData, CopyDone, Terminate, MD5
    password response, `START_REPLICATION ... LOGICAL` text with quoted
    identifiers and option literals, LSN format/parse.
  - `MessageDecoder`: incremental framing over a bytearray; split and
    coalesced input, length validation.
  - Backend body parsers: Authentication, ErrorResponse/NoticeResponse,
    ParameterStatus, BackendKeyData, RowDescription, DataRow,
    CommandComplete.
  - Replication payloads: `XLogData` ('w'), `PrimaryKeepalive` ('k'),
    `standby_status_update` ('r') and the PostgreSQL-epoch microsecond clock.
  - `ScramSha256Client` (RFC 5802/7677, no channel binding, empty SCRAM user
    like libpq; ASCII/SASLprep-stable passwords).
  - State machines: `StartupHandshake` (trust, cleartext, MD5, SCRAM-SHA-256),
    `SimpleQuery` (rows as UTF-8 text, error raised at ReadyForQuery,
    CopyBothResponse detection), `ReplicationStream`.
  - Imports only `base64`, `hashlib`, `hmac`, `os`, `struct`.
- `ppsqlreplication/__init__.py`: `LogicStreamReader` (and the coming
  `AsyncLogicStreamReader`) resolve lazily through module `__getattr__`, so
  importing `ppsqlreplication.pgwire` no longer imports psycopg2.
  `from ppsqlreplication import LogicStreamReader` keeps working.
- `tests/test_pgwire.py` (new, 32 tests): exact byte fixtures for every
  encoder; byte-by-byte and coalesced decoding; RFC 7677 SCRAM vector
  (client-first, client-final, server signature) plus forged-signature,
  nonce and `e=` rejection; MD5 vector cross-checked with the `md5(1)` CLI
  (`md51d3c07fdb4ced6f824217e9327c3e0a4`); a full SCRAM handshake against an
  independent server-side implementation written in the test; startup,
  query, copy-both and replication-stream message flows; a subprocess check
  that importing `ppsqlreplication.pgwire` loads none of psycopg2, socket,
  asyncio or ssl.

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python -m pytest -q tests/test_pgwire.py` | 32 passed in 0.19s |
| `.venv/bin/python -m pytest -q tests/` | 82 passed in 0.44s |

## Observed for later pcc rows (not exercised here)

Reading `~/my/pcc` at `a92f46671`: `pcc/stdlib/hmac.py` selects SHA-1 for
any non-None `digestmod` (so `hmac.new(k, m, hashlib.sha256)` would compute
HMAC-SHA1) and has no `compare_digest`; `pcc/stdlib/hashlib.py` has no
`pbkdf2_hmac`. The core uses the standard APIs; these are pcc-owned gaps.
