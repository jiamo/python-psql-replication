# 2026-08-23 — FIX-P0-NONE-FILTER-CTOR-CRASH

## What changed

- `ppsqlreplication/logic_stream.py`: `__init__` iterated `only_schemas`
  and `only_tables` unconditionally while both default to `None`, so
  constructing a reader without table/schema filters raised TypeError.
  The pair loop is now guarded by `if only_schemas and only_tables:`,
  and `options["add-tables"]` is only set when the computed
  `add_table_str` is non-empty (`use_add_table_option and add_table_str`).
- Restored `import json` in `logic_stream.py`: a prior edit had removed it
  while `json.loads` / `json.decoder.JSONDecodeError` are still used,
  breaking every stream read with NameError.
- `tests/test_logic_stream.py`: fixed two buggy tests that could never
  pass — `test_backoff_doubles_between_consecutive_failures` reassigned
  `cursor.read_message` and then called it from the replacement (infinite
  recursion; now captures the original bound method first), and
  `test_malformed_payload_wide_lsn_regression` asserted `next_lsn` after a
  second frame had legitimately overwritten it (now asserts after the idle
  poll, which is the frame that proves the wide-LSN regex parse).

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python -m pytest -q tests/test_logic_stream.py` | 15 passed |

Exit criteria met: constructing a reader with no filters succeeds
(`test_ctor_defaults_do_not_crash`), no `add-tables` option is sent when
filters are partial or absent (`test_no_add_tables_when_filters_partial`),
and `add-tables` is only sent when both `only_schemas` and `only_tables`
produce pairs (`test_add_tables_only_with_full_pairs`).
