# 2026-08-23 — PKG-P2-PYPROJECT-CUTOVER

## What changed

- `pyproject.toml` (new): single packaging source — `[project]` metadata
  (name `psql-replication`, version `0.0.6`, description, Apache 2
  license, author, `requires-python >=3.8`) and `dependencies =
  ["psycopg2-binary"]`. psycopg2 is declared exactly once. The plain
  `psycopg2` sdist cannot compile on Python 3.14 (clang build failure);
  `psycopg2-binary` is the distribution the project venv actually runs.
- `ppsqlreplication/__init__.py`: added `__version__ = "0.0.6"` (was
  missing; bumpversion-era config referenced it but the file never
  defined it).
- `legacy/` (new): retired scaffolding moved there via `git mv` —
  `setup.py`, `setup.cfg`, `.travis.yml`, `travis_pypi_setup.py`,
  `requirements.txt` (duplicated the psycopg2 pin), and the manual
  live-server script `test.py` (superseded by `tests/`).
- `README.rst`: removed badges for dead services — travis-ci.org,
  readthedocs (also pointed at the wrong project, `pfcm`) and pyup.
  The PyPI version badge remains.

## Gates

`pip` is disabled machine-wide (every invocation prints "pip is disabled.
Use uv instead"), so the install gate ran through uv, which is this
machine's sanctioned pip replacement:

| Gate | Result |
|---|---|
| `uv pip install --python .venv/bin/python --quiet -e .` | exit 0 (editable install from pyproject.toml; psycopg2-binary already satisfied) |
| `.venv/bin/python -c 'import ppsqlreplication; print(ppsqlreplication.__version__)'` | `0.0.6` (also `importlib.metadata.version('psql-replication')` -> `0.0.6`) |
| `.venv/bin/python -m pytest -q tests/` | 50 passed |

Exit criteria met: pyproject.toml is the single packaging source with
psycopg2 declared once; legacy setup files moved under `legacy/` and README
badges no longer reference dead services; editable install from pyproject
succeeds in the project venv.
