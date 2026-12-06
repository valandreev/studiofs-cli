#!/usr/bin/env bash
# Starts a local Redis test server (plain + TLS) for the SFS-1042 live tests.
# Bash port of start-redis-test-server.ps1 for Linux and macOS (bash 3.2+).
#
# Generates a private test CA, a server certificate for localhost/127.0.0.1, a
# random ACL password and a redis.conf under target/redis-test/, then
# (re)starts the Docker container and writes STUDIOFS_TEST_REDIS_URL and
# STUDIOFS_TEST_REDIS_TLS_URL into the repository .env. The password is never
# printed. The server is dedicated to tests: the live tests run FLUSHDB and
# change maxmemory-policy temporarily.
#
# Usage:
#   tools/redis-test/start-redis-test-server.sh [--plain-port N] [--tls-port N] [--name NAME]
#   tools/redis-test/start-redis-test-server.sh --stop
set -euo pipefail

PLAIN_PORT=6379
TLS_PORT=6380
CONTAINER_NAME="studiofs-test-redis"
STOP=0

while [ $# -gt 0 ]; do
    case "$1" in
        --plain-port) PLAIN_PORT="$2"; shift 2 ;;
        --tls-port) TLS_PORT="$2"; shift 2 ;;
        --name) CONTAINER_NAME="$2"; shift 2 ;;
        --stop) STOP=1; shift ;;
        -h|--help) sed -n '2,14p' "$0"; exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

# Same pinned image as the SFS-1040 harness (tools/redis-compat/servers.py).
IMAGE="redis:8.0.3@sha256:be0a135f1955140436b9114da96dd22fbedb874469400b6ef458cc0d42155de0"
REDIS_USER="studiofs"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
OUT_DIR="$REPO_ROOT/target/redis-test"
ENV_FILE="$REPO_ROOT/.env"
CONF_DIR="/usr/local/etc/redis"

remove_container() {
    if [ -n "$(docker ps -a --filter "name=^/${CONTAINER_NAME}\$" --quiet)" ]; then
        docker rm --force "$CONTAINER_NAME" >/dev/null
    fi
}

set_env_value() {
    # Replaces NAME=... in .env or appends it; other lines are kept.
    local name="$1" value="$2" tmp
    touch "$ENV_FILE"
    tmp="$(mktemp "${ENV_FILE}.XXXXXX")"
    awk -v name="$name" -v value="$value" '
        BEGIN { found = 0 }
        $0 ~ "^[[:space:]]*" name "[[:space:]]*=" { print name "=" value; found = 1; next }
        { print }
        END { if (!found) print name "=" value }
    ' "$ENV_FILE" >"$tmp"
    mv "$tmp" "$ENV_FILE"
}

wait_redis_ping() {
    local label="$1" deadline reply
    shift
    deadline=$(( $(date +%s) + 30 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        # REDISCLI_AUTH keeps the password off the command line.
        reply="$(docker exec -e "REDISCLI_AUTH=$PASSWORD" "$CONTAINER_NAME" \
            redis-cli --user "$REDIS_USER" "$@" ping 2>/dev/null || true)"
        if [ "$(printf '%s' "$reply" | tr -d '\r\n ')" = "PONG" ]; then
            return 0
        fi
        sleep 0.5
    done
    docker logs --tail 30 "$CONTAINER_NAME" || true
    echo "Redis $label endpoint did not answer PING within 30 s" >&2
    exit 1
}

if [ "$STOP" -eq 1 ]; then
    remove_container
    echo "Removed container $CONTAINER_NAME (the .env entries are left in place)."
    exit 0
fi

command -v openssl >/dev/null || { echo "openssl not found on PATH" >&2; exit 1; }
command -v docker >/dev/null || { echo "docker not found on PATH" >&2; exit 1; }

mkdir -p "$OUT_DIR"
(
    cd "$OUT_DIR"
    # Private test CA plus a localhost server certificate. The SAN must match
    # the host in the URL because StudioFS always validates certificates.
    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
        -keyout ca.key -out ca.crt -subj "/CN=studiofs-test-ca" 2>/dev/null
    openssl req -newkey rsa:2048 -nodes \
        -keyout redis.key -out redis.csr -subj "/CN=localhost" 2>/dev/null
    printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' >san.ext
    openssl x509 -req -in redis.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
        -days 3650 -out redis.crt -extfile san.ext 2>/dev/null
    # The container runs as uid redis; test-only keys must be readable by it on Linux.
    chmod 644 ca.key redis.key
)

PASSWORD="$(openssl rand -hex 32)"

# Satisfies the SFS-1042 admission rules: AOF always, no rewrite fsync skip, noeviction.
cat >"$OUT_DIR/redis.conf" <<EOF
bind 0.0.0.0
protected-mode no
port 6379
tls-port 6380
tls-cert-file $CONF_DIR/redis.crt
tls-key-file $CONF_DIR/redis.key
tls-ca-cert-file $CONF_DIR/ca.crt
tls-auth-clients no
appendonly yes
appendfsync always
no-appendfsync-on-rewrite no
maxmemory-policy noeviction
user default off
user $REDIS_USER on >$PASSWORD ~* &* +@all
EOF
chmod 644 "$OUT_DIR/redis.conf"

remove_container
# Host ports bind to 127.0.0.1 only, so protected-mode off does not expose the server.
docker run --detach --name "$CONTAINER_NAME" \
    --publish "127.0.0.1:${PLAIN_PORT}:6379" \
    --publish "127.0.0.1:${TLS_PORT}:6380" \
    --volume "${OUT_DIR}:${CONF_DIR}:ro" \
    "$IMAGE" redis-server "$CONF_DIR/redis.conf" >/dev/null

wait_redis_ping plain -p 6379
wait_redis_ping TLS --tls --cacert "$CONF_DIR/ca.crt" -h localhost -p 6380

CA_PATH="$OUT_DIR/ca.crt"
CA_PATH="${CA_PATH// /%20}"
set_env_value STUDIOFS_TEST_REDIS_URL "redis://${REDIS_USER}:${PASSWORD}@127.0.0.1:${PLAIN_PORT}/0"
set_env_value STUDIOFS_TEST_REDIS_TLS_URL "rediss://${REDIS_USER}:${PASSWORD}@localhost:${TLS_PORT}/0?tls_ca_file=${CA_PATH}"

echo "Redis test server $CONTAINER_NAME is up (plain 127.0.0.1:$PLAIN_PORT, TLS localhost:$TLS_PORT)."
echo "Wrote STUDIOFS_TEST_REDIS_URL and STUDIOFS_TEST_REDIS_TLS_URL to .env."
echo "Run: cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored"
