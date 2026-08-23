# 2026-08-23 — STREAM-P1-RECONNECT-BACKOFF

## What changed

- `ppsqlreplication/logic_stream.py`: `fetchone`'s `psycopg2.DatabaseError`
  handler previously closed the connection and continued immediately,
  hot-spinning while the server was down. It now:
  - increments a consecutive-failure counter `stream_errors`;
  - logs the failure at WARNING with the reconnect delay;
  - closes the broken connection inside a guarded try/except (a close
    failure is logged, not fatal);
  - marks the stream disconnected and sleeps a bounded backoff
    `min(30.0, 2 ** stream_errors)` before the loop reconnects;
  - resets `stream_errors` to 0 on the first successful read.
- `tests/test_logic_stream.py`:
  `test_database_error_closes_and_reconnects_with_new_connection` proves
  the broken connection is closed and a fresh connection is used;
  `test_backoff_doubles_between_consecutive_failures` proves consecutive
  failures sleep 2.0s then 4.0s and the counter resets after success.

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python -m pytest -q tests/test_logic_stream.py` | 15 passed |

Exit criteria met: a DatabaseError during read logs the failure, closes
the connection, and sleeps a bounded interval (exponential backoff capped
at 30s) before reconnecting.
