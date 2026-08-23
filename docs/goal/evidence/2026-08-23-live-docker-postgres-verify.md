# 2026-08-23 — LIVE-P1-DOCKER-POSTGRES-VERIFY

## What changed

- `scripts/live_verify.py` (new): repeatable live end-to-end verification
  of `LogicStreamReader` against a real PostgreSQL with wal2json. It
  provisions a replication slot, feeds an insert/update/delete in one
  transaction, streams through the reader, asserts the three decoded
  events, and cleans up (drops slot and table). Connection settings come
  from `PPSQL_VERIFY_*` env vars (defaults match the docker run below).
- Environment built for the verification:
  - `docker run -d --name ppsql-repl-verify -e POSTGRES_USER=replication
    -e POSTGRES_PASSWORD=password -e POSTGRES_DB=postgres -p 55432:5432
    quay.io/debezium/postgres:15` (wal_level=logical preset).
  - wal2json built inside the container from
    https://github.com/eulerto/wal2json (the debezium image bundles
    decoderbufs, not wal2json).
  - PG15 requires `output_plugin_libraries = 'wal2json'` before the
    library may be used as an output plugin; added to postgresql.conf and
    reloaded. The container's libc was upgraded by apt while the postgres
    master still mapped the old (deleted) libc, so the server had to be
    restarted to load the newly built plugin.

## Findings on the library contract

- `LogicStreamReader` takes `connection_settings` as a **DSN string**
  (`psycopg2.connect(self.connection_settings, ...)`), not a kwargs dict;
  the script passes a DSN built from env vars.
- The reader streams each wal2json transaction frame as one batch; a
  single commit produces one frame with all three changes.

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python scripts/live_verify.py` (run twice) | PASS ×2: slot created, insert/update/delete streamed and decoded as WriteRowEvent / UpdateRowEvent (after+before values) / DeleteRowEvent (old keys), slot and table cleaned up |
| `.venv/bin/python -m pytest -q tests/` | 50 passed (no regression) |

Exit criteria met: a Docker PostgreSQL with wal_level=logical and wal2json
streams real insert/update/delete changes into LogicStreamReader; the
verification script is repeatable — it provisions the slot, feeds changes,
asserts observed events, and cleans up.
