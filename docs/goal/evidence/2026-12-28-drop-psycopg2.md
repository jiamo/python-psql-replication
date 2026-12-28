# LogicStreamReader on the pgwire core; no psycopg2 dependency

## Why

`LogicStreamReader` was the only psycopg2 user, and it used psycopg2 only
as a transport: `psycopg2.connect` with `LogicalReplicationConnection`,
`start_replication`, `read_message` and `send_feedback`. The repository's
sans-I/O `pgwire` core already implements all of that for
`AsyncLogicStreamReader`, so psycopg2 was not a functional requirement.

## What changed

- `ppsqlreplication/logic_stream.py` is a blocking driver of `pgwire`:
  `open_socket` (TCP, SSLRequest, `ssl.SSLContext.wrap_socket`),
  `PgConnection` (startup, trust/cleartext/MD5/SCRAM-SHA-256, simple
  queries, COPY BOTH, standby status) and `LogicStreamReader`. It reuses
  `ConnectionSettings`, `_tls_context` and the retryable SQLSTATE classes
  from `aio.py`, whose code is unchanged (one comment edited).
- `LogicStreamReader` keeps its constructor arguments, `fetchone()`,
  iteration, `send_feedback()`, `close()` and `WalJsonError`. New keyword
  arguments: `status_interval` (default 10 s) and `ssl_context`; new
  `fetchone(timeout=...)` and context-manager support.
- Behavior that differs from the psycopg2 version:
  - Settings are parsed in the constructor; `slot_name` and `user` are
    required there (psycopg2 failed later, at connect).
  - Settings are a libpq keyword/value string or a dict with host, port,
    user, password, dbname, application_name, sslmode, sslrootcert and
    connect_timeout, the same as the asyncio reader. libpq-only features
    are not available: URI strings, Unix-domain sockets, PG* environment
    variables, `.pgpass`, service files, multiple hosts, GSSAPI and client
    certificates.
  - Idle feedback is time based (`status_interval`) instead of every 30
    empty polls, and keepalives that request a reply are answered.
  - `blocking=True` waits on the socket instead of sleeping 0.5 s per poll.
  - Failures reconnect only for retryable errors (OSError and SQLSTATE
    classes 08, 53, 55, 57), including at connect; other server errors
    such as a missing slot (42704) are raised.
  - After `close()`, `fetchone()` returns None instead of reconnecting.
- TLS in the blocking reader works on Python 3.8+ (no `start_tls` needed).
  Bytes sent after the server's `S` and before the handshake are refused
  (CVE-2021-23222) with a non-blocking `MSG_PEEK`.
- `pyproject.toml`: no dependencies and no `psycopg2` extra; the
  description no longer says it is built on psycopg2.
- `README.rst`, `AGENTS.md`: no psycopg2; a blocking reader example.
- `tests/test_logic_stream.py`: the fake-psycopg2 tests are replaced by 38
  tests against the scripted fake backend (`tests/fake_pg.py`) served on a
  background event-loop thread over loopback TCP.
- `tests/test_packaging.py`: both readers and every module import in a
  fresh interpreter with psycopg2 unimportable.
- `scripts/live_verify.py` uses only the package's blocking client, checks
  auth, TLS of both sessions and confirmed_flush_lsn, and fails if any
  psycopg2 module was imported. `scripts/live_verify.sh` runs it in
  plaintext, `sslmode=require` and `sslmode=verify-full`.

## Gates

`.venv/bin/python -m pytest -q tests/` (CPython 3.14.7), three runs:

```
153 passed in 7.60s
153 passed in 7.64s
153 passed in 7.92s
```

No psycopg2 installed: wheel from `uv build`, installed with pytest into
fresh virtual environments; the reader, pgwire, packet, row event, util and
packaging tests run against the installed package with `python -I`:

```
Python 3.15.3: 121 passed in 3.24s     psycopg packages installed: 0
Python 3.8.20: 114 passed, 7 skipped   psycopg packages installed: 0
```

The 7 skips on 3.8 are TLS tests whose fake backend needs asyncio
`start_tls` (3.11+) on the server side.

Wheel metadata has no `Requires-Dist` and no `Provides-Extra`.

`PPSQL_VERIFY_PORT=55433 bash scripts/live_verify.sh` (Docker PostgreSQL
15.20, SCRAM-SHA-256; `.venv` has psycopg2 2.9.12 installed and the script
asserts it was not imported):

```
blocking reader, plaintext       tls=off   confirmed_flush_lsn=1602710  PASS
asyncio reader,  plaintext       tls=off   confirmed_flush_lsn=160BEB0  PASS
blocking reader, require         tls=on    confirmed_flush_lsn=1615C68  PASS
asyncio reader,  require         tls=on    confirmed_flush_lsn=161E078  PASS
asyncio reader,  verify-full     tls=on    confirmed_flush_lsn=1625898  PASS
blocking reader, verify-full     tls=on    confirmed_flush_lsn=1631B50  PASS
```

Each run checked the session and the replication (walsender) session TLS
state and that insert, update and delete arrived in order. No container was
left behind.

`bash scripts/pcc_native_verify.sh --auth trust` with
`PCC_CHECKOUT` = a new linked worktree of pcc `origin/main` `a06a4b7be`
(no local changes), after waiting for the shared performance lock:

```
>> input key: c241ff2393ef66dd
>> compiled in 142s, peak tree RSS 2.08 GiB
>> dynamic dependencies: /usr/lib/libSystem.B.dylib
CPython: auth=trust tls=off  confirmed_flush_lsn=1602730  PASS
native:  auth=trust tls=off  confirmed_flush_lsn=160BED8  PASS
>> PASS: native output matches CPython (LSN values normalized)
```

The earlier native binary (key `c657023dab049ae4`) left the blocking reader
out: it contained only the string `No module named
'ppsqlreplication.logic_stream'`. The new binary contains
`ppsqlreplication.logic_stream` and `MSG_PEEK`, so pcc now compiles the
blocking reader into the asyncio program's closure. The native run executes
only the asyncio reader; the blocking reader has not run natively.

## Remaining

- The blocking reader has not been compiled and run as a native program.
- No PyPI release: published 0.0.8 still requires psycopg2-binary.

## PCC history note

PCC `main` was rewritten after `fbe19d920` (2026-12-21). The TLS commits
recorded on 2026-12-23 are on `main` with the same patch IDs under new
SHAs: `e133cfe73` is `1828a8d07` and `c0a8f0334` is `5db87334e`.
`014409802`, the minimum revision checked by `scripts/pcc_native_verify.sh`,
is unchanged. pcc-gateway `b3cc15e` is still on its `main`.
