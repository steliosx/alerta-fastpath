#!/usr/bin/env bash
# Run just the synthetic installed-wheel migration qualification.
set -euo pipefail
repo=$(git rev-parse --show-toplevel)
out=${1:?Provide a new evidence directory outside the source checkout}
mkdir -m 700 "$out"
out=$(realpath "$out")
rig=$(mktemp -d)
cleanup() { rm -rf -- "$rig"; }
trap cleanup EXIT
control=42625dcc389fb3f2317c581fb617b6d44b6123ce
candidate=b8bd741adaecc9a5a2874ee0d7c83933a8f73173
export PIP_DISABLE_PIP_VERSION_CHECK=1
export SOURCE_DATE_EPOCH=1796256000
python -m venv "$rig/build"
"$rig/build/bin/python" -m pip install --quiet --no-deps --require-hashes -r "$repo/locks/build.txt"
mkdir -p "$rig/site" "$rig/wheels"
cp "$repo/bench/site_hooks/plugin/"{synthetic_site.py,pyproject.toml} "$rig/site"
"$rig/build/bin/python" -m pip wheel --quiet --no-index --no-deps --no-build-isolation -w "$rig/wheels" "$rig/site"
plugin=("$rig"/wheels/synthetic_fastpath_site_hooks-*.whl)
for arm in control candidate; do
  commit=${!arm}
  src="$rig/$arm/src"
  venv="$rig/$arm/venv"
  destination="$rig/$arm/wheel"
  mkdir -p "$src" "$destination"
  git -C "$repo" archive "$commit" | tar -x -C "$src"
  "$rig/build/bin/python" -m pip wheel --quiet --no-index --no-deps --no-build-isolation -w "$destination" "$src"
  wheel=("$destination"/alerta_fastpath-*.whl)
  python -m venv "$venv"
  "$venv/bin/python" -m pip install --quiet --no-deps --require-hashes -r "$src/locks/build.txt"
  "$venv/bin/python" -m pip install --quiet --no-deps --require-hashes --no-build-isolation \
    -r "$src/locks/runtime.txt" -r "$src/locks/server.txt"
  "$venv/bin/python" -m pip install --quiet --no-deps --no-index "${wheel[0]}" "${plugin[0]}"
  "$venv/bin/python" -m pip check
  (cd "$rig" && "$venv/bin/python" -I "$repo/bench/site_hooks/trial.py" --disposable-local \
    --arm "$arm" --source "$commit" --wheel "${wheel[0]}" --plugin-wheel "${plugin[0]}") > "$out/$arm.json"
done
python "$repo/bench/site_hooks/compare.py" "$out/control.json" "$out/candidate.json" > "$out/comparison.json"
