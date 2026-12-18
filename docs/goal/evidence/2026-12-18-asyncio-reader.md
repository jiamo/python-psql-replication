# 2026-12-18 — PROTO-P1-ASYNCIO-READER

## What changed

- `ppsqlreplication/aio.py` (new):
  - `parse_dsn` / `ConnectionSettings`: libpq keyword/value strings or dicts
    (host, port, user, password, dbname, application_name, sslmode,
    sslrootcert, connect_timeout); TCP only.
  - `PgConnection`: `asyncio.open_connection` streams driving
    `pgwire.StartupHandshake` (trust, cleartext, MD5, SCRAM-SHA-256),
    `query()` (simple protocol; the connection stays usable after a server
    error), `start_replication()`, `send_status()`, `close()` (sends
    Terminate). `read_message()` waits on `StreamReader.read`, i.e. socket
    readability.
  - `AsyncLogicStreamReader`: same constructor filters as
    `LogicStreamReader` plus `status_interval` and `ssl_context`;
    `await fetchone(timeout=None)`, `async for`, `async with`,
    `send_feedback(lsn=None, keep_live=False)` with the psycopg2 reader's
    semantics. Keepalives that request a reply are answered at once; flush
    feedback is sent every `status_interval` seconds (idle ticks advance to
    the last decoded transaction's `nextlsn`, like the psycopg2 reader's idle
    path) and after empty transactions. Connection errors and SQLSTATE
    classes 08/53/55/57 reconnect with exponential backoff (cap 30s) from the
    last flushed LSN; other server errors (e.g. 42704 missing slot, 28P01)
    are raised.
- `ppsqlreplication/wal2json.py` (new): `WalJsonError`,
  `allowed_event_list`, `add_tables_option` and `decode_payload` moved out of
  `logic_stream.py` so both readers share them. `logic_stream.py` imports
  them; `logic_stream.WalJsonError` and `LogicStreamReader.allowed_event_list`
  keep their names and behavior.
- `tests/fake_pg.py` (new): scripted loopback fake backend (SSLRequest,
  four auth methods incl. an RFC 5802 server-side SCRAM, simple queries,
  scripted COPY BOTH with frames, byte-by-byte frames, keepalives, waits for
  client status updates, CopyDone and connection drops).
- `tests/test_aio.py` (new, 35 tests).

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python -m pytest -q tests/test_aio.py` | 35 passed in 1.04s (repeated 5×: 35 passed each run) |
| `.venv/bin/python -m pytest -q tests/` | 117 passed in 1.47s |

Covered: DSN parsing; all four auth methods plus wrong-password rejection;
query errors leaving the connection usable; insert/update/delete decoding
and the exact START_REPLICATION text (slot quoting, start LSN, options);
table/schema/event filters and `add-tables`; byte-by-byte frames; keepalive
reply; empty-transaction feedback; idle timeout with periodic feedback
advancing to `nextlsn`; no feedback when the interval is long; explicit and
keep-live feedback; async iteration ending on close; missing slot raised
without retry; active slot retried with 2s backoff; dropped connection and
server-ended copy reconnecting from the flushed LSN; malformed frame raising
`WalJsonError`; `import ppsqlreplication.aio` not loading psycopg2.

The first run of the import check also asserted `ssl` was absent and
failed: CPython's own `asyncio` imports `ssl` (`asyncio.sslproto`). The
exit criterion is psycopg2 only, so the assertion was narrowed to that.
