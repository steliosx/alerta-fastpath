#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=${1:?Supply output JSON path}
rig=$(mktemp -d)
trap 'rm -rf -- "$rig"' EXIT
control=ee0a36cfec03187bd0c9863d9de663c9b92561b7
candidate=8eaa4813f596b4e093ffdb2b56ad3e64d90953a4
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
(cd "$rig" && "$rig/control/venv/bin/python" -I "$root/bench/operator_readback/trial.py" --disposable-local --rig "$rig" --control "$control" --candidate "$candidate") > "$out"
