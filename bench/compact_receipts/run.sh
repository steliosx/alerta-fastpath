#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
out=${1:?Supply a new evidence directory}
mkdir -m 700 "$out"
out=$(realpath "$out")
rig=$(mktemp -d)
trap 'rm -rf -- "$rig"' EXIT
control=e5bf89d23ec418a22bf03a62b74a9610dc056abe
candidate=b64cd94f6d99857ef6d46bde042545d77d408867
export PIP_DISABLE_PIP_VERSION_CHECK=1
export SOURCE_DATE_EPOCH=1796256000
for arm in control candidate; do
  sha=${!arm}
  src="$rig/$arm/src"; wheels="$rig/$arm/wheels"; py="$rig/$arm/venv/bin/python"
  mkdir -p "$src" "$wheels"
  git -C "$root" archive "$sha" | tar -x -C "$src"
  python -m venv "$rig/$arm/venv"
  "$py" -m pip install --quiet --no-deps --require-hashes -r "$src/locks/build.txt"
  "$py" -m pip install --quiet --no-deps --no-build-isolation --require-hashes -r "$src/locks/runtime.txt" -r "$src/locks/server.txt"
  "$py" -m pip wheel --quiet --no-deps --no-build-isolation --no-index -w "$wheels" "$src"
  app=("$wheels"/alerta_fastpath*.whl)
  "$py" -m pip install --quiet --no-deps --no-index "${app[0]}"
  "$py" -m pip check
  (cd "$rig" && "$py" -I "$root/bench/compact_receipts/trial.py" --disposable-local \
    --arm "$arm" --source "$sha" --wheel "${app[0]}") > "$out/$arm.json"
done
python "$root/bench/compact_receipts/compare.py" "$out/control.json" "$out/candidate.json" > "$out/comparison.json"
