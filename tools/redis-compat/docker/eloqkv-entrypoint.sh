#!/bin/sh
# Renders /tmp/eloqkv.ini from the image template on every start (the container
# IP can change after SIGKILL + docker start), then execs eloqkv as PID 1.
set -eu

ELOQ_HOME=/opt/eloqkv
TEMPLATE=$ELOQ_HOME/conf/eloqkv.ini
INI=/tmp/eloqkv.ini

die() {
  echo "eloqkv-entrypoint: $*" >&2
  exit 2
}

is_bool() {
  case $2 in true | false) ;; *) die "$1 must be true or false" ;; esac
}

is_uint() {
  case $2 in '' | *[!0-9]*) die "$1 must be a non-negative integer" ;; esac
}

# set_ini KEY VALUE: drop any (possibly commented) KEY line, then add KEY = VALUE
# inside [local], where the binary reads it. Values here never contain '|'.
set_ini() {
  sed -i -e "/^#*[[:space:]]*$1[[:space:]]*=/d" \
    -e "/^\[local\]/a $1 = $2" "$INI"
}

# First non-loopback IPv4 address; falls back to the ini default.
container_ip() {
  for addr in $(hostname -i 2>/dev/null || true); do
    case $addr in
      127.* | *:*) ;;
      *) echo "$addr"; return 0 ;;
    esac
  done
  echo 127.0.0.1
}

cp "$TEMPLATE" "$INI"
set_ini ip "$(container_ip)"
set_ini port 6379
set_ini bind_all true
set_ini eloq_data_path /data
set_ini enable_data_store true
set_ini txlog_group_replica_num 1
set_ini node_group_replica_num 1

# Consume the known options and keep every other argument in order.
n=$#
while [ "$n" -gt 0 ]; do
  arg=$1
  shift
  n=$((n - 1))
  case $arg in
    --enable_wal=*) v=${arg#*=}; is_bool enable_wal "$v"; set_ini enable_wal "$v" ;;
    --enable_io_uring=*) v=${arg#*=}; is_bool enable_io_uring "$v"; set_ini enable_io_uring "$v" ;;
    --core_number=*) v=${arg#*=}; is_uint core_number "$v"; set_ini core_number "$v" ;;
    --node_memory_limit_mb=*) v=${arg#*=}; is_uint node_memory_limit_mb "$v"; set_ini node_memory_limit_mb "$v" ;;
    *) set -- "$@" "$arg" ;;
  esac
done

cd "$ELOQ_HOME"
export LD_LIBRARY_PATH="$ELOQ_HOME/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
exec ./bin/eloqkv --config "$INI" "$@"
