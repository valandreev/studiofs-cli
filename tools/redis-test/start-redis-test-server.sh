#!/usr/bin/env bash
# Starts a local Redis test server (plain + TLS) for the transport live tests.
# Bash port of start-redis-test-server.ps1 for Linux and macOS (bash 3.2+).
#
# Generates a private test CA, a server certificate for localhost/127.0.0.1, a
# random ACL password and a redis.conf under target/redis-test/stands/<name>/,
# then (re)starts the Docker container and writes STUDIOFS_TEST_REDIS_URL and
# STUDIOFS_TEST_REDIS_TLS_URL into the env file (the repository .env by
# default). Each container name gets its own files, so a second stand (other
# name, ports and --env-file) does not touch the first. The password is never
# printed.
#
# Usage:
#   tools/redis-test/start-redis-test-server.sh [--plain-port N] [--tls-port N] [--name NAME] [--env-file PATH]
#   tools/redis-test/start-redis-test-server.sh [--name NAME] --stop
set -euo pipefail

PLAIN_PORT=6379
TLS_PORT=6380
CONTAINER_NAME="studiofs-test-redis"
ENV_FILE=""
STOP=0

while [ $# -gt 0 ]; do
    case "$1" in
        --plain-port) PLAIN_PORT="$2"; shift 2 ;;
        --tls-port) TLS_PORT="$2"; shift 2 ;;
        --name) CONTAINER_NAME="$2"; shift 2 ;;
        --env-file) ENV_FILE="$2"; shift 2 ;;
        --stop) STOP=1; shift ;;
        -h|--help) sed -n '2,15p' "$0"; exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

# Lowercase letters, digits, '_' and '-' only: a subset of Docker's rule that
# also maps each name to exactly one directory on case-insensitive filesystems
# (macOS, Windows) and has no trailing dot that Windows would strip.
NAME_HINT="invalid container name: use lowercase letters, digits, '_' and '-', starting with a letter or digit"
case "$CONTAINER_NAME" in
    [a-z0-9]*) ;;
    *) echo "$NAME_HINT" >&2; exit 2 ;;
esac
case "$CONTAINER_NAME" in
    *[!a-z0-9_-]*) echo "$NAME_HINT" >&2; exit 2 ;;
esac

# Same pinned Valkey 9.2.1 image as redis_event_log_live.rs and tools/local-backend.py.
IMAGE="valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70"
REDIS_USER="studiofs"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
BASE_DIR="$REPO_ROOT/target/redis-test"
OUT_DIR="$BASE_DIR/stands/$CONTAINER_NAME"
if [ -z "$ENV_FILE" ]; then ENV_FILE="$REPO_ROOT/.env"; fi
case "$ENV_FILE" in /*) ;; *) ENV_FILE="$PWD/$ENV_FILE" ;; esac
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
            valkey-cli --user "$REDIS_USER" "$@" ping 2>/dev/null || true)"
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
# mkdir, chmod and rm below would follow a symlinked component out of the
# repository, so every component below the repository root is checked.
for dir in "$REPO_ROOT/target" "$BASE_DIR" "$BASE_DIR/stands" "$OUT_DIR"; do
    if [ -L "$dir" ]; then
        echo "$dir is a symlink; refusing to write or delete through it" >&2
        exit 1
    fi
done
mkdir -p "$OUT_DIR"
chmod 700 "$BASE_DIR" "$BASE_DIR/stands" "$OUT_DIR"
# Drop this stand's previous files and the shared, world-readable layout of
# older script versions.
rm -rf "$CA_DIR" "$SERVER_DIR" "$BASE_DIR/ca" "$BASE_DIR/server"
rm -f "$BASE_DIR"/ca.key "$BASE_DIR"/ca.crt "$BASE_DIR"/ca.srl "$BASE_DIR"/redis.key \
    "$BASE_DIR"/redis.crt "$BASE_DIR"/redis.csr "$BASE_DIR"/san.ext "$BASE_DIR"/redis.conf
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

# Satisfies the admission rules: AOF always, no rewrite fsync skip, noeviction.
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

# Rootless Docker maps the invoking user to container 0, as in local-backend.py.
# Start Valkey directly there so the image cannot switch away from the file owner.
security_options="$(docker info --format '{{range .SecurityOptions}}{{println .}}{{end}}')"
identity=(--user "$(id -u):$(id -g)")
command_args=(valkey-server "$CONF_DIR/redis.conf")
if grep -Fxq name=rootless <<<"$security_options"; then
    identity=(--user 0:0 --cap-drop ALL --entrypoint valkey-server)
    command_args=("$CONF_DIR/redis.conf")
fi

remove_container
# Host ports bind to 127.0.0.1 only, so protected-mode off does not expose the server.
# --user lets Redis read the owner-only files without widening their permissions.
docker run --detach --name "$CONTAINER_NAME" \
    --label "studiofs.test-server=redis-sfs1042" \
    "${identity[@]}" \
    --publish "127.0.0.1:${PLAIN_PORT}:6379" \
    --publish "127.0.0.1:${TLS_PORT}:6380" \
    --volume "${SERVER_DIR}:${CONF_DIR}:ro" \
    "$IMAGE" "${command_args[@]}" >/dev/null

wait_redis_ping plain -p 6379
wait_redis_ping TLS --tls --cacert "$CONF_DIR/ca.crt" -h localhost -p 6380

CA_PATH="$(urlencode "$SERVER_DIR/ca.crt")"
set_env_value STUDIOFS_TEST_REDIS_URL "redis://${REDIS_USER}:${PASSWORD}@127.0.0.1:${PLAIN_PORT}/0"
set_env_value STUDIOFS_TEST_REDIS_TLS_URL "rediss://${REDIS_USER}:${PASSWORD}@localhost:${TLS_PORT}/0?tls_ca_file=${CA_PATH}"

echo "Redis test server $CONTAINER_NAME is up (plain 127.0.0.1:$PLAIN_PORT, TLS localhost:$TLS_PORT)."
echo "Wrote STUDIOFS_TEST_REDIS_URL and STUDIOFS_TEST_REDIS_TLS_URL to $ENV_FILE."
echo "Run: cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored"
