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
    local owner
    if [ -n "$(docker ps -a --filter "name=^/${CONTAINER_NAME}\$" --quiet)" ]; then
        # Only remove containers this script created (see the studiofs.test-server label in docker run).
        owner="$(docker inspect --format '{{ index .Config.Labels "studiofs.test-server" }}' "$CONTAINER_NAME")" || owner=""
        if [ "$owner" != "redis-sfs1042" ]; then
            echo "container $CONTAINER_NAME exists but was not created by this script; remove it yourself or pass -ContainerName/--name" >&2
            exit 1
        fi
        docker rm --force "$CONTAINER_NAME" >/dev/null
    fi
}

urlencode() {
    # Percent-encodes every byte except unreserved characters; LC_ALL=C makes ${#s} count bytes.
    local LC_ALL=C s="$1" out="" i c enc
    for (( i=0; i<${#s}; i++ )); do
        c="${s:i:1}"
        case "$c" in
            [A-Za-z0-9._~-]) out="$out$c" ;;
            *) printf -v enc '%%%02X' "'$c"; out="$out$enc" ;;
        esac
    done
    printf '%s' "$out"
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
        # REDISCLI_AUTH keeps the password off the command line: docker exec copies it from this env prefix.
        reply="$(REDISCLI_AUTH="$PASSWORD" docker exec -e REDISCLI_AUTH "$CONTAINER_NAME" \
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

# Secrets are owner-only (dirs 0700, files 0600). The CA key stays in ca/ and is
# never mounted; only server/ is mounted, and Redis runs as the invoking user.
umask 077
CA_DIR="$OUT_DIR/ca"
SERVER_DIR="$OUT_DIR/server"
mkdir -p "$OUT_DIR"
chmod 700 "$OUT_DIR"
# Drop earlier layouts, including world-readable files from older script versions.
rm -rf "$CA_DIR" "$SERVER_DIR"
rm -f "$OUT_DIR"/ca.key "$OUT_DIR"/ca.crt "$OUT_DIR"/ca.srl "$OUT_DIR"/redis.key \
    "$OUT_DIR"/redis.crt "$OUT_DIR"/redis.csr "$OUT_DIR"/san.ext "$OUT_DIR"/redis.conf
mkdir -p "$CA_DIR" "$SERVER_DIR"
(
    cd "$OUT_DIR"
    # Private test CA plus a localhost server certificate. The SAN must match
    # the host in the URL because StudioFS always validates certificates.
    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
        -keyout ca/ca.key -out server/ca.crt -subj "/CN=studiofs-test-ca" 2>/dev/null
    openssl req -newkey rsa:2048 -nodes \
        -keyout server/redis.key -out ca/redis.csr -subj "/CN=localhost" 2>/dev/null
    printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' >ca/san.ext
    openssl x509 -req -in ca/redis.csr -CA server/ca.crt -CAkey ca/ca.key \
        -CAserial ca/ca.srl -CAcreateserial -days 3650 -out server/redis.crt \
        -extfile ca/san.ext 2>/dev/null
)

PASSWORD="$(openssl rand -hex 32)"

# Satisfies the SFS-1042 admission rules: AOF always, no rewrite fsync skip, noeviction.
# AOF goes to /tmp because the image's /data belongs to uid redis, not the invoking user.
cat >"$SERVER_DIR/redis.conf" <<EOF
dir /tmp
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

remove_container
# Host ports bind to 127.0.0.1 only, so protected-mode off does not expose the server.
# --user lets Redis read the owner-only files without widening their permissions.
docker run --detach --name "$CONTAINER_NAME" \
    --label "studiofs.test-server=redis-sfs1042" \
    --user "$(id -u):$(id -g)" \
    --publish "127.0.0.1:${PLAIN_PORT}:6379" \
    --publish "127.0.0.1:${TLS_PORT}:6380" \
    --volume "${SERVER_DIR}:${CONF_DIR}:ro" \
    "$IMAGE" redis-server "$CONF_DIR/redis.conf" >/dev/null

wait_redis_ping plain -p 6379
wait_redis_ping TLS --tls --cacert "$CONF_DIR/ca.crt" -h localhost -p 6380

CA_PATH="$(urlencode "$SERVER_DIR/ca.crt")"
set_env_value STUDIOFS_TEST_REDIS_URL "redis://${REDIS_USER}:${PASSWORD}@127.0.0.1:${PLAIN_PORT}/0"
set_env_value STUDIOFS_TEST_REDIS_TLS_URL "rediss://${REDIS_USER}:${PASSWORD}@localhost:${TLS_PORT}/0?tls_ca_file=${CA_PATH}"

echo "Redis test server $CONTAINER_NAME is up (plain 127.0.0.1:$PLAIN_PORT, TLS localhost:$TLS_PORT)."
echo "Wrote STUDIOFS_TEST_REDIS_URL and STUDIOFS_TEST_REDIS_TLS_URL to .env."
echo "Run: cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored"
