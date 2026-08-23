# 2026-08-23 — FIX-P0-IGNORED-SCHEMAS-FILTER

## What changed

- `ppsqlreplication/packet.py`: in `EventWrapper.__init__` the
  `ignored_schemas` branch tested `schema in ignored_tables`, so an
  ignored schema only filtered when the same name also sat in
  `ignored_tables` — ignored schemas never filtered on their own.
  Changed to `schema in ignored_schemas`. The `ignored_tables` branch
  keeps testing the table field.
- `tests/test_packet.py`: added
  `test_ignored_schemas_filters_by_schema_not_table`, a regression test
  that passes `ignored_schemas={"secret"}` together with
  `ignored_tables={"unrelated_table"}` and asserts only the
  non-ignored-schema event survives.

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python -m pytest -q tests/test_packet.py` | 6 passed |

Exit criteria met: `ignored_schemas` filters by the schema field,
`ignored_tables` filters by the table field (`test_only_and_ignored_tables`
also still green), and the regression test proves an ignored-schema event
is dropped.
