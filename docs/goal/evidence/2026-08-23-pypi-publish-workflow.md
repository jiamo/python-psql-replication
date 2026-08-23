# Evidence: PyPI publish workflow (pcc-style trusted publishing)

Date: 2026-08-23
Task: PKG-P2-PYPI-PUBLISH-WORKFLOW

## What changed

- Added `.github/workflows/pypi.yml`, ported from `~/my/pcc/.github/workflows/workflow.yml`:

  - Trigger: `on: release: types: [published]` — publish happens when a GitHub
    Release is published (same as pcc; no push/tag trigger).
  - Job `pypi-publish` on `ubuntu-latest` with `environment: pypi` and
    `permissions: id-token: write` — **trusted publishing** via GitHub OIDC.
    No API token or password is stored in the repo (unlike the archived
    Travis `travis_pypi_setup.py` RSA-encrypted-password approach).
  - Steps: checkout -> setup-python 3.13 -> `pip install build` ->
    `python -m build` -> `pypa/gh-action-pypi-publish@release/v1`.
  - Adaptation vs pcc: pcc publishes **sdist only** because its
    `hatch_build.py` hook self-compiles a native `pcc` binary on the user's
    machine. `psql-replication` is pure Python, so the workflow builds
    **both sdist and wheel** (`python -m build`, no custom hook needed).
  - The file documents the one-time PyPI-side trusted-publisher setup
    (project `psql-replication`, provider GitHub, owner `jiamo`, repo
    `python-psql-replication`, workflow `pypi.yml`, environment `pypi`).

## Gates run

- `python3 scripts/goal_state.py validate` -> `OK: 11 tasks validated`
- `uv build` -> `Successfully built dist/psql_replication-0.0.6.tar.gz`
  and `dist/psql_replication-0.0.6-py3-none-any.whl` (pyproject.toml is
  the single packaging source; `uv` is the sanctioned local build tool
  because pip is disabled machine-wide; `build/` and `dist/` are
  gitignored).
- `.venv/bin/python -m pytest -q tests/` -> `50 passed in 0.24s`

## Open boundary

One-time owner action on PyPI: register the trusted publisher for
`psql-replication` (publisher must match the workflow name and environment
exactly). Until then the workflow exists but has nothing to publish against
on the first release.
