#!/usr/bin/env bash
set -euo pipefail
repo=$(git rev-parse --show-toplevel)
here="$repo/bench/cpython"
out=${1:?path for final evidence}
rig=$(mktemp -d)
trap 'rm -rf -- "$rig"' EXIT
src=8aa86dde12b471715441ba8be53c65baca12c3e0
export SOURCE_DATE_EPOCH=1796256000 PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1
export PATH="$FASTPATH_PG_BINDIR:$PATH"
"$PY312" -I "$here/artifacts.py" download "$rig"
mkdir "$rig/src" "$rig/site-wheels"
git archive "$src" | tar -x -C "$rig/src"
cp -r "$here/site" "$rig/site"
for arm in 312 314; do
  mkdir -p "$rig/$arm/local" "$rig/$arm/app"
  if [[ $arm == 312 ]]; then interp="$PY312"; else interp="$PY314"; fi
  "$interp" -m venv "$rig/$arm/venv"
  py="$rig/$arm/venv/bin/python"
  "$py" -m pip install -q --no-index --find-links "$rig/upstream" --no-deps --require-hashes --only-binary=:all: -r "$here/locks/$arm-build.txt"
  "$py" -m pip wheel -q --no-index --no-build-isolation --no-deps --wheel-dir "$rig/$arm/local" "$rig/upstream/psycopg2-2.9.11.tar.gz"
  "$py" -I "$here/artifacts.py" wheels "$rig" "$arm"
  "$py" -m pip install -q --no-index --find-links "$rig/upstream" --find-links "$rig/$arm/local" --no-deps --require-hashes --only-binary=:all: -r "$rig/$arm/installed.lock"
  if [[ $arm == 312 ]]; then
    "$py" -m pip wheel -q --no-build-isolation --no-index --no-deps --wheel-dir "$rig/site-wheels" "$rig/site"
  else
    "$PY312" - "$rig/src/setup.py" <<'PY'
from pathlib import Path
import sys
p=Path(sys.argv[1])
s=p.read_text()
a="python_requires='>=3.12,<3.13'"
assert s.count(a)==1
p.write_text(s.replace(a,"python_requires='>=3.12,<3.15'"))
PY
  fi
  builder="$rig/312/venv/bin/python"
  "$builder" -m pip wheel -q --no-build-isolation --no-index --no-deps --wheel-dir "$rig/$arm/app" "$rig/src"
  app=("$rig/$arm/app/"*.whl)
  site=("$rig/site-wheels/"*.whl)
  "$py" -m pip install -q --no-index --no-deps "${app[0]}" "${site[0]}"
  "$py" -m pip check
  "$py" -I "$here/artifacts.py" environment "$rig" "$arm" > "$rig/$arm/environment.json"
  (cd "$rig" && "$py" -I -m unittest discover -s "$rig/src/fastpath_tests" -p 'test_operator_*.py')
  (cd "$rig" && "$py" -I "$here/site_contract.py" --disposable-local --arm candidate --source "$src" --wheel "${app[0]}" --plugin-wheel "${site[0]}") > "$rig/$arm/contract.json"
done
"$PY312" -I "$here/artifacts.py" compare "$rig/312/app/"*.whl "$rig/314/app/"*.whl
"$rig/312/venv/bin/python" -I "$here/trial.py" "$rig" "$src" > "$out"
