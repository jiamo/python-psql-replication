# psycopg2 becomes an optional extra

## What changed

Only `ppsqlreplication/logic_stream.py` (`LogicStreamReader`) imports
psycopg2. `aio.py`, `pgwire.py`, `wal2json.py`, `packet.py`, `row_event.py`
and `util.py` import only the standard library, and `__init__.py` already
imports both readers lazily.

- `pyproject.toml`: `dependencies = []`. The new `psycopg2` extra holds
  `psycopg2-binary`.
- `README.rst`: an Install section shows `pip install psql-replication` for
  the asyncio reader and `pip install "psql-replication[psycopg2]"` for
  `LogicStreamReader`.
- `tests/test_packaging.py`: a fresh interpreter with psycopg2 made
  unimportable imports `AsyncLogicStreamReader` and every non-psycopg2
  module, loads no `psycopg2*` module, and gets `ImportError` with
  `name == "psycopg2"` from `LogicStreamReader`.

No file under `ppsqlreplication/` or `scripts/` changed. The native gate key
in `scripts/pcc_native_verify.sh` hashes `ppsqlreplication/*.py` and the
program, so the recorded native results still apply to these sources.

Upgrade note: an existing install that runs `pip install -U
psql-replication` and uses `LogicStreamReader` must add the extra (or keep
psycopg2 installed). The version stays 0.0.8 here; the next release sets it.

## Gates

`.venv/bin/python -m pytest -q tests/` (CPython 3.14.7):

```
130 passed in 5.27s
```

Wheel install check. `uv build --wheel --sdist` (uv 0.13.3) metadata, same
in the wheel `METADATA` and the sdist `PKG-INFO`:

```
Requires-Python: >=3.8
Provides-Extra: psycopg2
Requires-Dist: psycopg2-binary; extra == "psycopg2"
```

Fresh `uv venv` (CPython 3.15.0), wheel installed without extras, probe run
with `python -I` outside the checkout:

```
Package          Version
psql-replication 0.0.8
AsyncLogicStreamReader: ppsqlreplication.aio
psycopg2: absent (No module named 'psycopg2')
LogicStreamReader: ModuleNotFoundError: No module named 'psycopg2'
```

Fresh `uv venv`, wheel installed with `[psycopg2]`:

```
Package          Version
psql-replication 0.0.8
psycopg2-binary  2.9.13
AsyncLogicStreamReader: ppsqlreplication.aio
psycopg2: 2.9.13 (dt dec pq3 ext lo64)
LogicStreamReader: ppsqlreplication.logic_stream
```

## Remaining

No PyPI release was made. Published 0.0.8 still requires psycopg2-binary.
