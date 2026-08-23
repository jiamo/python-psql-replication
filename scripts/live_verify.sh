#!/usr/bin/env bash
# One-command live verification with guaranteed cleanup.
#
# - First run: builds a one-time image (ppsql-repl-verify:ready) that
#   contains postgres 15 + wal2json + output_plugin_libraries config, so
#   later runs skip the apt/compile step entirely.
# - Starts a container on host port $PPSQL_VERIFY_PORT (default 55432),
#   runs scripts/live_verify.py, and ALWAYS removes the container on exit
#   (success or failure) via the EXIT trap. Nothing is left running.
set -euo pipefail

IMAGE_TAG="ppsql-repl-verify:ready"
CONTAINER="ppsql-repl-verify"
HOST_PORT="${PPSQL_VERIFY_PORT:-55432}"
BASE_IMAGE="quay.io/debezium/postgres:15"
CONF="/var/lib/postgresql/data/postgresql.conf"

cleanup() {
    docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cd "$(dirname "$0")/.."

wait_ready() {
    for _ in $(seq 1 45); do
        docker exec "$CONTAINER" pg_isready -U replication >/dev/null 2>&1 && return 0
        sleep 1
    done
    echo "ERROR: container $CONTAINER never became ready" >&2
    exit 1
}

prepare_image() {
    echo ">> one-time prepare: building $IMAGE_TAG (apt deps + wal2json)..."
    cleanup
    docker run -d --name "$CONTAINER" \
        -e POSTGRES_USER=replication -e POSTGRES_PASSWORD=password \
        -e POSTGRES_DB=postgres -p "${HOST_PORT}:5432" "$BASE_IMAGE" >/dev/null
    wait_ready
    # Install build deps. apt may partially fail on this base image
    # (libcurl4-gnutls vs libcurl3-gnutls dpkg clash); the toolchain is
    # what matters. apt can also upgrade libc while the postgres master
    # still maps the old one, so restart before compiling wal2json: the
    # plugin must link against the libc the server actually runs.
    docker exec "$CONTAINER" bash -c \
        "apt-get update -qq >/dev/null 2>&1; DEBIAN_FRONTEND=noninteractive apt-get install -y -qq build-essential postgresql-server-dev-15 git >/dev/null 2>&1" || true
    docker exec "$CONTAINER" bash -c \
        "command -v gcc >/dev/null && command -v git >/dev/null && command -v pg_config >/dev/null" \
        || { echo "ERROR: build toolchain unavailable (gcc/git/pg_config)" >&2; exit 1; }
    docker restart "$CONTAINER" >/dev/null
    wait_ready
    docker exec "$CONTAINER" bash -c \
        "cd /tmp && git clone --depth 1 https://github.com/eulerto/wal2json 2>/dev/null; cd wal2json && make >/dev/null 2>&1 && make install >/dev/null 2>&1"
    docker exec "$CONTAINER" bash -c \
        "ls /usr/lib/postgresql/15/lib/wal2json.so" >/dev/null \
        || { echo "ERROR: wal2json build failed" >&2; exit 1; }
    # Whitelist wal2json as output plugin (PG15+). $PGDATA is a VOLUME and
    # is NOT captured by docker commit, so a runtime postgresql.conf edit
    # would be lost. Instead drop an initdb hook into
    # /docker-entrypoint-initdb.d (not a volume): it runs after initdb and
    # appends wal2json into the plugin list before the server starts.
    docker exec "$CONTAINER" bash -c "
        cat > /docker-entrypoint-initdb.d/zz-wal2json.sh <<'EOF'
#!/bin/bash
set -e
if grep -q 'wal2json' \"\$PGDATA/postgresql.conf\"; then
    exit 0
fi
if grep -q 'output_plugin_libraries' \"\$PGDATA/postgresql.conf\"; then
    sed -i \"s/^\\(output_plugin_libraries\\\\s*=\\\\s*'[^']*\\\\)'/\\\\1, wal2json'/\" \"\$PGDATA/postgresql.conf\"
else
    echo \"output_plugin_libraries = 'wal2json'\" >> \"\$PGDATA/postgresql.conf\"
fi
EOF
        chmod +x /docker-entrypoint-initdb.d/zz-wal2json.sh"
    docker commit "$CONTAINER" "$IMAGE_TAG" >/dev/null
    cleanup
    echo ">> image $IMAGE_TAG ready (subsequent runs skip preparation)"
}

if ! docker image inspect "$IMAGE_TAG" >/dev/null 2>&1; then
    prepare_image
fi

echo ">> starting verification container"
cleanup
docker run -d --name "$CONTAINER" \
    -e POSTGRES_USER=replication -e POSTGRES_PASSWORD=password \
    -e POSTGRES_DB=postgres -p "${HOST_PORT}:5432" "$IMAGE_TAG" >/dev/null
wait_ready

echo ">> running live verification"
.venv/bin/python scripts/live_verify.py

echo ">> PASS; removing container (cleanup trap)"
