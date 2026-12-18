#!/bin/sh
set -eu
command -v python3 >/dev/null || { echo 'Install Python 3.9 or later first.' >&2; exit 1; }
exec python3 -I -B "$(dirname "$0")/release/install_cli.py" "$@"
