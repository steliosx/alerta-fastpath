#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=${1:?Supply a fresh output JSON path}
out=$(realpath -m "$out")
[[ ! -e "$out" && ! -e "$out.partial" ]]
rig=$(mktemp -d)
trap 'rm -rf -- "$rig"' EXIT
python -m venv "$rig/venv"
py="$rig/venv/bin/python"
"$py" -m pip install -q --no-deps --require-hashes -r "$root/locks/build.txt"
"$py" -m pip install -q --no-deps --no-build-isolation --require-hashes -r "$root/locks/runtime.txt" -r "$root/locks/server.txt"
"$py" -m pip download -q --index-url https://pypi.org/simple --no-deps --only-binary=:all: --require-hashes -r "$root/bench/urgency_sort/upstream.lock" -d "$rig"
"$py" -m pip install -q --no-deps --no-index "$rig/alerta_server-9.1.0-py2.py3-none-any.whl"
"$py" -m pip check
(cd "$rig" && PYTHONPATH="$root/bench/stock_prepared_open" "$py" -m unittest discover -s "$root/bench/stock_prepared_open" -p test_study.py)
"$py" -m pip install -q --target "$rig/diagnostic-modules" --only-binary=:all: --no-deps --require-hashes -r "$root/bench/stock_prepared_open/diagnostic.lock"
(cd "$rig" && "$py" -I "$root/bench/stock_prepared_open/study.py" "$rig" "$out.partial") > "$out"
