#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=${1:?Supply output JSON path}
rig=$(mktemp -d)
trap 'rm -rf -- "$rig"' EXIT
python -m venv "$rig/venv"
py="$rig/venv/bin/python"
"$py" -m pip install -q --no-deps --require-hashes -r "$root/locks/build.txt"
"$py" -m pip install -q --no-deps --no-build-isolation --require-hashes -r "$root/locks/runtime.txt" -r "$root/locks/server.txt"
"$py" -m pip download -q --index-url https://pypi.org/simple --no-deps --only-binary=:all: --require-hashes -r "$root/bench/urgency_sort/upstream.lock" -d "$rig"
"$py" -m pip install -q --no-deps --no-index "$rig/alerta_server-9.1.0-py2.py3-none-any.whl"
"$py" -m pip check
(cd "$rig" && "$py" -I "$root/bench/urgency_sort/upstream.py" "$rig") > "$out"
