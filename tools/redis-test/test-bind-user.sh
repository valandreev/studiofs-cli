#!/usr/bin/env bash
# Run with bash tools/redis-test/test-bind-user.sh
# Exercise the actual launch arguments without starting Docker or writing .env.
set -euo pipefail
cd "$(dirname "$0")/../.."
mkdir -p target
tmp="$(mktemp -d "$PWD/target/redis-bind.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/tools/redis-test"
cp tools/redis-test/start-redis-test-server.sh "$tmp/tools/redis-test/"
cat >"$tmp/docker" <<'MOCK'
#!/usr/bin/env bash
case "$1" in
    info) printf '%s\n' name=seccomp "$option" ;;
    ps) ;;
    run)
        printf '%s\0' "$@" >>"$tmp/actual"
        exit 42 ;;
    *) exit 1 ;;
esac
MOCK
chmod 700 "$tmp/docker"
export PATH="$tmp:$PATH"
export tmp option
stand=studiofs-test-redis
server="$tmp/target/redis-test/stands/$stand/server"
conf=/usr/local/etc/redis
image=valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70
for option in name=rootless name=cgroupns; do
    if [ "$option" = name=rootless ]; then
        identity=(--user 0:0 --cap-drop ALL --entrypoint valkey-server)
        command_args=("$conf/redis.conf")
    else
        identity=(--user "$(id -u):$(id -g)")
        command_args=(valkey-server "$conf/redis.conf")
    fi
    # NUL separators preserve argument boundaries, including spaces in paths.
    printf '%s\0' run --detach --name "$stand" \
        --label studiofs.test-server=redis-sfs1042 "${identity[@]}" \
        --publish 127.0.0.1:6379:6379 --publish 127.0.0.1:6380:6380 \
        --volume "$server:$conf:ro" "$image" "${command_args[@]}" >"$tmp/expected"
    rm -f "$tmp/actual"
    status=0
    bash "$tmp/tools/redis-test/start-redis-test-server.sh" || status=$?
    [ "$status" = 42 ]
    cmp "$tmp/expected" "$tmp/actual"
    echo "$option docker run arguments passed"
done
