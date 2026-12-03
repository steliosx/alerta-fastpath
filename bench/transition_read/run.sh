#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=${1:?Supply output JSON path}
rig=$(mktemp -d)
trap 'rm -rf -- "$rig"' EXIT
control=4277a04969847153e88880839db7a62089ea5a07
candidate=e9fb41d5351b93972ed9d6a56172c72c824a650c
export SOURCE_DATE_EPOCH=1796256000 PIP_DISABLE_PIP_VERSION_CHECK=1
materialized=8ded561eca8f5997e91693d6c96e8222da2d53d5
for arm in control candidate materialized; do
 sha=${!arm}
 src="$rig/$arm/src"
 wheels="$rig/$arm/wheels"
 py="$rig/$arm/venv/bin/python"
 mkdir -p "$src" "$wheels"
 git -C "$root" archive "$sha" | tar -x -C "$src"
 python -m venv "$rig/$arm/venv"
 "$py" -m pip install -q --no-deps --require-hashes -r "$src/locks/build.txt"
 "$py" -m pip install -q --no-deps --no-build-isolation --require-hashes -r "$src/locks/runtime.txt" -r "$src/locks/server.txt"
 "$py" -m pip wheel -q --no-deps --no-build-isolation --no-index -w "$wheels" "$src"
 wheel=("$wheels"/alerta_fastpath*.whl)
 "$py" -m pip install -q --no-deps --no-index "${wheel[0]}"
 "$py" -m pip check
 (cd "$rig" && "$py" -I -m unittest discover -s "$src/fastpath_tests" -p test_request_flows.py)
done
(cd "$rig" && "$rig/control/venv/bin/python" -I "$root/bench/transition_read/trial.py" --disposable-local --rig "$rig" --control "$control" --candidate "$candidate" --materialized "$materialized") > "$out"
