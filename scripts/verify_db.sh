# Docker PostgreSQL 15 + wal2json helpers shared by the verification scripts.
# Source this file from bash; it defines functions and variables only.
#
#   IMAGE_TAG / CONTAINER / HOST_PORT   (HOST_PORT from $PPSQL_VERIFY_PORT, default 55432)
#   verify_db_cleanup                   remove the container (safe to call any time)
#   verify_db_ensure_image              build the one-time ready image if missing
#   verify_db_start [scram|trust]       start a fresh container and wait for it
#   verify_db_enable_ssl                test CA, DNS SAN certificate + ssl=on via reload

IMAGE_TAG="ppsql-repl-verify:ready"
CONTAINER="ppsql-repl-verify-$$"
VERIFY_TLS_DIR=""
HOST_PORT="${PPSQL_VERIFY_PORT:-55432}"
BASE_IMAGE="quay.io/debezium/postgres:15"

verify_db_cleanup() {
    if [ -n "$VERIFY_TLS_DIR" ]; then
        rm -rf "$VERIFY_TLS_DIR"
        VERIFY_TLS_DIR=""
    fi
    docker rm -f -v "$CONTAINER" >/dev/null 2>&1 || true
}

verify_db_wait_ready() {
    for _ in $(seq 1 45); do
        docker exec "$CONTAINER" pg_isready -U replication >/dev/null 2>&1 && return 0
        sleep 1
    done
    echo "ERROR: container $CONTAINER never became ready" >&2
    return 1
}

verify_db_ensure_image() {
    docker image inspect "$IMAGE_TAG" >/dev/null 2>&1 && return 0
    echo ">> one-time prepare: building $IMAGE_TAG (apt deps + wal2json)..."
    verify_db_cleanup
    docker run -d --name "$CONTAINER" \
        -e POSTGRES_USER=replication -e POSTGRES_PASSWORD=password \
        -e POSTGRES_DB=postgres -p "127.0.0.1:${HOST_PORT}:5432" "$BASE_IMAGE" >/dev/null
    verify_db_wait_ready
    # apt may partially fail on this base image (libcurl4-gnutls vs
    # libcurl3-gnutls); the toolchain is what matters. apt can also upgrade
    # libc under the running server, so restart before compiling wal2json.
    docker exec "$CONTAINER" bash -c \
        "apt-get update -qq >/dev/null 2>&1; DEBIAN_FRONTEND=noninteractive apt-get install -y -qq build-essential postgresql-server-dev-15 git >/dev/null 2>&1" || true
    docker exec "$CONTAINER" bash -c \
        "command -v gcc >/dev/null && command -v git >/dev/null && command -v pg_config >/dev/null" \
        || { echo "ERROR: build toolchain unavailable (gcc/git/pg_config)" >&2; return 1; }
    docker restart "$CONTAINER" >/dev/null
    verify_db_wait_ready
    docker exec "$CONTAINER" bash -c \
        "cd /tmp && git clone --depth 1 https://github.com/eulerto/wal2json 2>/dev/null; cd wal2json && make >/dev/null 2>&1 && make install >/dev/null 2>&1"
    docker exec "$CONTAINER" bash -c "ls /usr/lib/postgresql/15/lib/wal2json.so" >/dev/null \
        || { echo "ERROR: wal2json build failed" >&2; return 1; }
    # $PGDATA is a VOLUME (not captured by docker commit): whitelist wal2json
    # (PG15+ output_plugin_libraries) from an initdb hook instead.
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
    verify_db_cleanup
    echo ">> image $IMAGE_TAG ready (subsequent runs skip preparation)"
}

# scram (default): password auth, SCRAM-SHA-256 for TCP connections.
# trust: no authentication for TCP connections.
verify_db_start() {
    local auth="${1:-scram}"
    local auth_env=(-e POSTGRES_PASSWORD=password)
    if [ "$auth" = "trust" ]; then
        auth_env=(-e POSTGRES_HOST_AUTH_METHOD=trust)
    fi
    verify_db_cleanup
    docker run -d --name "$CONTAINER" -e POSTGRES_USER=replication "${auth_env[@]}" \
        -e POSTGRES_DB=postgres -p "127.0.0.1:${HOST_PORT}:5432" "$IMAGE_TAG" >/dev/null
    verify_db_wait_ready
}

# Keep only the public CA on the host while the clients run. The leaf has
# deliberately no IP SAN, so connecting by address cannot pass verify-full.
verify_db_make_certs() (
    set -eu
    umask 077
    cd "$1"
    if [ "$(uname -s)" = Darwin ]; then
        # Only the temporary server test fixture uses the system certificate tool.
        PATH=/usr/bin:/bin
    fi
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=Replication Test CA" \
        -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign" -addext "subjectKeyIdentifier=hash" \
        -keyout ca.key -out ca.crt 2>ca.log
    openssl req -newkey rsa:2048 -nodes -subj /CN=localhost \
        -keyout server.key -out server.csr 2>server.log
    cat > server.ext <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid:always
EOF
    openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -set_serial 1 \
        -days 1 -extfile server.ext -out server.crt
    rm -f ca.key
)

verify_db_enable_ssl() {
    VERIFY_TLS_DIR=$(mktemp -d)
    local dir="$VERIFY_TLS_DIR"
    verify_db_make_certs "$dir"
    docker cp "$dir/server.crt" "$CONTAINER:/var/lib/postgresql/data/server.crt" >/dev/null
    docker cp "$dir/server.key" "$CONTAINER:/var/lib/postgresql/data/server.key" >/dev/null
    rm -f "$dir/server.key"
    docker exec "$CONTAINER" bash -c \
        'chown postgres:postgres "$PGDATA/server.crt" "$PGDATA/server.key" && chmod 600 "$PGDATA/server.key"'
    docker exec "$CONTAINER" psql -U replication -d postgres -qAt \
        -c "ALTER SYSTEM SET ssl = on" -c "SELECT pg_reload_conf()" >/dev/null
}

verify_db_client_env() {
    export PPSQL_VERIFY_SSLMODE="$1"
    if [ "$1" = verify-full ]; then
        export PPSQL_VERIFY_HOST=localhost
        export PPSQL_VERIFY_SSLROOTCERT="${VERIFY_TLS_DIR:?TLS is not configured}/ca.crt"
    fi
}
