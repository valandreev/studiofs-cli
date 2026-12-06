#!/bin/sh
# Creates /data/lavik.data only when it is missing, so restarts on an existing
# volume keep the data, then execs lavik as PID 1 (signals and strace -p 1 hit it).
# ponytail: a leading config-file positional is not supported; lavik requires it
# to be the first argument, and this wrapper puts its own flags first.
set -eu

DATA=/data/lavik.data
DATA_SIZE_MB=1024

die() {
  echo "lavik-entrypoint: $*" >&2
  exit 2
}

# Consume --data-size-mb; keep every other argument in order for lavik.
n=$#
while [ "$n" -gt 0 ]; do
  arg=$1
  shift
  n=$((n - 1))
  case $arg in
    --data-size-mb=*)
      DATA_SIZE_MB=${arg#*=}
      case $DATA_SIZE_MB in
        '' | *[!0-9]*) die "--data-size-mb must be a positive integer" ;;
      esac
      [ "$DATA_SIZE_MB" -gt 0 ] || die "--data-size-mb must be a positive integer"
      ;;
    *) set -- "$@" "$arg" ;;
  esac
done

if [ ! -e "$DATA" ]; then
  # lavik opens an existing data file; fallocate reserves blocks, truncate is the fallback.
  fallocate -l "${DATA_SIZE_MB}M" "$DATA" 2>/dev/null \
    || truncate -s "${DATA_SIZE_MB}M" "$DATA"
fi

exec /opt/lavik/lavik \
  --bind=0.0.0.0 \
  --port=6379 \
  --data-file="$DATA" \
  --rdb-dir=/data \
  --logtostderr \
  "$@"
