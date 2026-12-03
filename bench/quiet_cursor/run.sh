#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=${1:?Supply output JSON path}
rig=$(mktemp -d)
trap 'rm -rf -- "$rig"' EXIT
control=981e7fe3a5019eed14af5e8c56e6bf3b564c996e
candidate=d844fee81aab2ead7e848c524165072fc8b852e8
export SOURCE_DATE_EPOCH=1796256000 PIP_DISABLE_PIP_VERSION_CHECK=1
for arm in control candidate; do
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
 (cd "$rig" && "$py" -I -m unittest discover -s "$src/fastpath_tests" -p 'test_operator_*.py')
done
(cd "$rig" && "$rig/control/venv/bin/python" -I "$root/bench/quiet_cursor/trial.py" "$rig" "$control" "$candidate") > "$out"
