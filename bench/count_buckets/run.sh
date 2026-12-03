#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=${1:?Supply output JSON path}
rig=$(mktemp -d)
trap 'rm -rf -- "$rig"' EXIT
sha=35767df59ecd38c1d57f2e48ee55a97773fe0cc8
mkdir -p "$rig/src" "$rig/wheels"
git -C "$root" archive "$sha" | tar -x -C "$rig/src"
python -m venv "$rig/venv"
py="$rig/venv/bin/python"
"$py" -m pip install -q --no-deps --require-hashes -r "$rig/src/locks/build.txt"
"$py" -m pip install -q --no-deps --no-build-isolation --require-hashes -r "$rig/src/locks/runtime.txt" -r "$rig/src/locks/server.txt"
"$py" -m pip wheel -q --no-deps --no-build-isolation --no-index -w "$rig/wheels" "$rig/src"
"$py" -m pip install -q --no-deps --no-index "$rig"/wheels/alerta_fastpath*.whl
"$py" -m pip check
(cd "$rig" && "$py" -I "$root/bench/count_buckets/trial.py" "$rig" "$sha") > "$out"
