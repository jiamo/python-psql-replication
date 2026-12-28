# Remove the blocking LogicStreamReader (2026-12-28)

Task: `FIX-P1-DROP-BLOCKING-READER`

## Why

The maintainer decided the blocking reader has no purpose. The package now
has one reader, `AsyncLogicStreamReader`. This is a breaking change for
0.0.x users, so the version is 0.1.0.

## What changed

- Deleted `ppsqlreplication/logic_stream.py`, `tests/test_logic_stream.py`
  and `scripts/live_verify.py`.
- `ppsqlreplication/__init__.py`: `__all__` is `["AsyncLogicStreamReader"]`;
  `__version__` is 0.1.0. `pyproject.toml` version is 0.1.0.
- `scripts/live_verify.sh` runs only the asyncio reader (plaintext,
  `sslmode=require`, `sslmode=verify-full`, all with SCRAM).
- `tests/test_packaging.py` checks that the reader imports with psycopg2
  unimportable and that `LogicStreamReader` and
  `ppsqlreplication.logic_stream` no longer import. The pgwire test that
  required `LogicStreamReader` is removed.
- README describes one reader and adds "Upgrading from 0.0.x".
  AGENTS.md, the `aio` and `wal2json` docstrings no longer mention a blocking
  reader.

Nothing was published. `.github/workflows/pypi.yml` runs only on a published
GitHub release.

## Gates

- `.venv/bin/python -m pytest -q tests/`: 115 passed in 6.10 s
  (153 before, minus the 38 blocking-reader tests and the pgwire export test,
  plus the new removal test).
- `PPSQL_VERIFY_PORT=55433 bash scripts/live_verify.sh` against Docker
  PostgreSQL 15.20 with SCRAM: exit 0, three PASS lines, container removed.
  - plaintext: tls=off, confirmed_flush_lsn 1602730
  - `sslmode=require`: tls=on, confirmed_flush_lsn 160BED8
  - `sslmode=verify-full`: tls=on, confirmed_flush_lsn 1615CB0
- Wheel built with `uv build --wheel`: `psql_replication-0.1.0-py3-none-any.whl`
  contains `__init__`, `aio`, `packet`, `pgwire`, `row_event`, `util` and
  `wal2json`, with no `Requires-Dist`. In a fresh CPython 3.15 venv run with
  `python -I`, `AsyncLogicStreamReader` imports, `__all__` is
  `['AsyncLogicStreamReader']` and `from ppsqlreplication import
  LogicStreamReader` raises ImportError. Only `psql-replication` is installed.

## Not run

The native gate (`scripts/pcc_native_verify.sh`) was not rerun. Its program,
`scripts/live_verify_async.py`, never imports the removed module; the last
native pass (pcc `a06a4b7be`, task `FIX-P1-DROP-PSYCOPG2`) compiled it in only
as unused code.
