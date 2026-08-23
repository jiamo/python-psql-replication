# 2026-08-23 — OPS-P1-VERIFY-AUTO-CLEANUP

## What changed

- `scripts/live_verify.sh` (new): one-command live verification with
  guaranteed cleanup.
  - **First run** builds a one-time image `ppsql-repl-verify:ready`
    (postgres 15 + compiled wal2json + whitelist config); later runs skip
    the apt/compile step and start from the ready image.
  - The container is **always removed on exit** via an `EXIT` trap
    (`docker rm -f`), success or failure — nothing is left running.
  - Pitfalls handled, learned from the first live verification:
    - The base image's apt mixes `libcurl3-gnutls`/`libcurl4-gnutls`
      (dpkg clash); the install failure is tolerated as long as
      gcc/git/pg_config exist.
    - apt can upgrade libc while the postgres master still maps the old
      (deleted) one; the script restarts the container before compiling
      wal2json so the plugin links against the libc the server runs.
    - PG15 requires whitelisting in `output_plugin_libraries`; the base
      image already sets `'pgoutput, test_decoding, decoderbufs'`, so
      wal2json is appended into that list.
    - `$PGDATA` is a VOLUME and is not captured by `docker commit`, so the
      config edit is delivered via a `/docker-entrypoint-initdb.d/zz-
      wal2json.sh` hook (not a volume), which runs after initdb and before
      the server starts.

## Gates

| Gate | Result |
|---|---|
| `bash scripts/live_verify.sh && ! docker ps --filter name=ppsql-repl-verify --format '{{.Names}}' \| grep -q ppsql-repl-verify` | PASS ×2 (first run: full one-time prepare; second: fast path); insert/update/delete streamed and decoded; no container left running after either run |

Exit criteria met: one wrapper command provisions docker postgres +
wal2json, runs the live verification, and removes the container on exit
(success or failure); no verification container is left running after the
wrapper finishes.
