# 2026-08-23 — STREAM-P1-BLOCKING-MODE

## What changed

- `ppsqlreplication/logic_stream.py`: `LogicStreamReader.__init__` gains a
  `blocking=False` flag. When a replication poll returns no packet:
  - default mode: `fetchone` returns `None` on the first idle poll, so
    existing callers keep working unchanged;
  - blocking mode: `fetchone` sleeps 0.5s and polls again instead of
    returning `None`, so iteration continues across WAL quiet periods.
- Idle keepalive feedback is unchanged and still fires every 30
  consecutive empty polls (`send_feedback(self.next_lsn)`), so a blocking
  reader never stalls the slot during long quiet periods.
- `tests/test_logic_stream.py`: `test_blocking_mode_waits_through_idle`
  proves two idle polls sleep 0.5s each then deliver the next batch;
  `test_blocking_mode_sends_periodic_keepalive` proves 31 idle polls emit
  exactly one keepalive feedback before the next message;
  `test_fetchone_none_on_idle_by_default` proves the default mode returns
  `None` without sleeping.

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python -m pytest -q tests/test_logic_stream.py` | 15 passed |
| `.venv/bin/python -m pytest -q tests/` | 50 passed |

Exit criteria met: the blocking flag makes `fetchone` wait through idle
polls with 0.5s sleeps and periodic keepalive feedback; the default stays
return-None-on-idle so existing callers keep working.
