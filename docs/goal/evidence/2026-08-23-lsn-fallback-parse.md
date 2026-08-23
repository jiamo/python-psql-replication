# 2026-08-23 — FIX-P0-LSN-FALLBACK-PARSE

## What changed

- `ppsqlreplication/logic_stream.py`: the `JSONDecodeError` fallback in
  `fetchone` previously sliced exactly 11 characters after `"nextlsn":"`,
  which misparses LSNs whose high part is wider than two hex digits (high
  parts vary from 1 to 8 digits, e.g. `7FFFFFFF/FFFFFFFF`). The fallback
  now runs `re.search(r'"nextlsn"\s*:\s*"([0-9A-Fa-f]+/[0-9A-Fa-f]+)"')`
  over the raw payload (decoding bytes first), parses any valid-width LSN,
  and raises `WalJsonError` when no LSN can be extracted.
- `tests/test_logic_stream.py`: `test_malformed_payload_wide_lsn_regression`
  feeds a non-JSON frame containing the wide LSN `7FFFFFFF/FFFFFFFF` and
  proves `reader.next_lsn` is parsed correctly; `test_malformed_payload_
  without_lsn_raises` proves a payload with no parseable LSN raises
  `WalJsonError`. (Both were adjusted earlier to be self-consistent: the
  wide-LSN test asserts after the idle poll instead of after a later frame
  overwrote `next_lsn`.)

## Gates

| Gate | Result |
|---|---|
| `.venv/bin/python -m pytest -q tests/test_logic_stream.py` | 15 passed |

Exit criteria met: fallback extraction uses a regex over the raw payload
(no fixed-width slicing) and parses LSNs of any valid width, proven by the
wide-high-part regression test.
