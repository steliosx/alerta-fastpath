#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
rig=${1:?Supply a private directory for both wheels and environments}
stock=ed6795f5515b4aee264535214e05400fa332f0e1
fastpath=51730b84031ffa70b50823f72899da8632665638
export SOURCE_DATE_EPOCH=1796256000
for arm in stock fastpath; do
    sha=${!arm}
    src="$rig/$arm/src"
    wheels="$rig/$arm/wheels"
    py="$rig/$arm/venv/bin/python"
    mkdir -p "$src" "$wheels"
    git -C "$root" archive "$sha" | tar -xf - -C "$src"
    python -m venv "$rig/$arm/venv"
    "$py" -m pip install --quiet --no-deps --require-hashes -r "$root/locks/build.txt"
    "$py" -m pip install --quiet --no-deps --no-build-isolation --require-hashes -r "$root/locks/runtime.txt" -r "$root/locks/server.txt"
    "$py" -m pip wheel --quiet --no-deps --no-build-isolation --no-index --wheel-dir "$wheels" "$src"
    "$py" -m pip install --quiet --no-deps --no-index "$wheels"/*.whl
    "$py" -m pip check
done
