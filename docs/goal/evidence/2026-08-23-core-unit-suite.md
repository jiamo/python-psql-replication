# 2026-08-23 — TEST-P1-CORE-UNIT-SUITE

## What changed

- `tests/test_util.py`: offline LSN conversion tests — four parametrized
  round-trips (`2F/804EE880`, `0/0`, `7FFFFFFF/FFFFFFFF`, `FF/1`) plus a
  wide-high-part regression.
- `ppsqlreplication/util.py`: `int_lsn_to_str` padded the low part to 8
  hex digits (`%X/%08X`), which broke round-trips for canonical Postgres
  spellings like `0/0` and `FF/1`. Changed to `%X/%X` so
  str→int→str round-trips exactly. The function is not referenced by any
  production call site (only `str_lsn_to_int` is), so this is formatting-
  only and cannot affect stream behavior.
- `tests/test_row_event.py`: insert/write, update (before/after) and
  delete (old keys) wal2json payloads decode, and the `row` property
  decodes lazily.
- `tests/test_logic_stream.py`: fake-cursor stream coverage — filtered
  batches (`test_fetchone_returns_filtered_events`,
  `test_fetchone_skips_fully_filtered_batches`), malformed payloads
  (`test_malformed_payload_wide_lsn_regression`,
  `test_malformed_payload_without_lsn_raises`), idle feedback throttling
  (`test_idle_keepalive_feedback_after_thirty_polls`,
  `test_feedback_does_not_regress_lsn`) and error reconnects
  (`test_database_error_closes_and_reconnects_with_new_connection`,
  `test_backoff_doubles_between_consecutive_failures`).

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python -m pytest -q tests/` | 50 passed |

Exit criteria met: LSN conversions round-trip incl. wide high parts
offline; insert/update/delete row events decode lazily; fake-cursor stream
tests cover filtered batches, malformed payloads, idle feedback throttling
and error reconnects.
