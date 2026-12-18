# 2026-12-18 — LIVE-P1-ASYNC-DOCKER-VERIFY

## What changed

- `scripts/live_verify_async.py` (new): psycopg2-free live check. An ordinary
  `PgConnection` drops/creates the `wal2json` slot, creates the table and
  feeds insert/update/delete as one simple-protocol Query (one implicit
  transaction); `AsyncLogicStreamReader` streams it back; the program asserts
  the same events as `scripts/live_verify.py`, reports and checks the auth
  method and TLS of the admin session (`pg_stat_ssl`) and of the replication
  session (`pg_stat_replication` joined with `pg_stat_ssl` by
  `application_name`), sends feedback and waits until the slot's
  `confirmed_flush_lsn` reaches the reader's `flush_lsn`, then cleans up
  (slot drop retries SQLSTATE 55006 while the walsender exits).
- `scripts/verify_db.sh` (new): Docker helpers (ready image, start with
  `scram` or `trust`, TLS enablement with a host-made self-signed
  certificate, cleanup) shared by the live and native wrappers.
- `scripts/live_verify.sh`: sources the helpers; runs the psycopg2 check, the
  asyncio check in plaintext, enables TLS, runs the asyncio check with
  `sslmode=require`; container removed by the EXIT trap.

## Gate

`bash scripts/live_verify.sh && ! docker ps --filter name=ppsql-repl-verify --format '{{.Names}}' | grep -q ppsql-repl-verify`

Ran three times (first run built the image; second after adding the
replication-session TLS check; third after moving the Docker code into
`verify_db.sh`). All exited 0. Final run (abridged):

```
PASS: live insert/update/delete streamed and decoded correctly
session: auth=scram-sha-256 tls=off server_version=15.20 (Debian 15.20-1.pgdg12+1)
replication stream: tls=false
feedback: reader flush_lsn=160BE58 confirmed_flush_lsn=160BE58
PASS: async insert/update/delete streamed, decoded and confirmed
session: auth=scram-sha-256 tls=on server_version=15.20 (Debian 15.20-1.pgdg12+1)
replication stream: tls=true
feedback: reader flush_lsn=1615BF0 confirmed_flush_lsn=1615BF0
PASS: async insert/update/delete streamed, decoded and confirmed
>> PASS; removing container (cleanup trap)
gate_rc=0
```

Observed events in both asyncio runs:

```
WriteRowEvent  public.verify_async_t  {'values': {'id': 1, 'data': 'live-async-marker'}}
UpdateRowEvent public.verify_async_t  {'after_values': {'id': 1, 'data': 'live-async-marker-updated'}, 'before_values': {'id': 1}}
DeleteRowEvent public.verify_async_t  {'values': {'id': 1}}
```

Server: `quay.io/debezium/postgres:15` + wal2json built from its default
branch (15.20). Client: CPython 3.14.7.
