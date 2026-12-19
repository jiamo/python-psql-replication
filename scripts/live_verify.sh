#!/usr/bin/env bash
# One-command live verification with guaranteed cleanup.
#
# - First run: builds a one-time image (ppsql-repl-verify:ready) that
#   contains postgres 15 + wal2json + output_plugin_libraries config, so
#   later runs skip the apt/compile step entirely.
# - Starts a container on host port $PPSQL_VERIFY_PORT (default 55432) and
#   runs, in order: the psycopg2 LogicStreamReader check, the asyncio reader
#   in plaintext with SCRAM, then the asyncio reader over TLS with SCRAM.
# - ALWAYS removes the container on exit (success or failure) via the EXIT
#   trap. Nothing is left running.
set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck source=scripts/verify_db.sh
. scripts/verify_db.sh
trap verify_db_cleanup EXIT

verify_db_ensure_image

echo ">> starting verification container"
verify_db_start scram

echo ">> running live verification (psycopg2 LogicStreamReader)"
.venv/bin/python scripts/live_verify.py

echo ">> running live verification (asyncio reader, plaintext, SCRAM)"
PPSQL_VERIFY_SSLMODE=disable PPSQL_VERIFY_EXPECT_AUTH=scram-sha-256 PPSQL_VERIFY_EXPECT_TLS=0 \
    .venv/bin/python scripts/live_verify_async.py

echo ">> enabling TLS on the server"
verify_db_enable_ssl

echo ">> running live verification (asyncio reader, sslmode=require, SCRAM)"
PPSQL_VERIFY_SSLMODE=require PPSQL_VERIFY_EXPECT_AUTH=scram-sha-256 PPSQL_VERIFY_EXPECT_TLS=1 \
    .venv/bin/python scripts/live_verify_async.py

echo ">> running live verification (asyncio reader, sslmode=verify-full, SCRAM)"
verify_db_client_env verify-full
PPSQL_VERIFY_EXPECT_AUTH=scram-sha-256 PPSQL_VERIFY_EXPECT_TLS=1 \
    .venv/bin/python scripts/live_verify_async.py

echo ">> PASS; removing container (cleanup trap)"
