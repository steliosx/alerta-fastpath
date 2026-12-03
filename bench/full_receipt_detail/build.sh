#!/usr/bin/env bash
set -euo pipefail
root=$(git rev-parse --show-toplevel)
rig=${1:?private wheel environment directory}
mkdir -p "$rig"
for arm in upstream control previous candidate; do
    src="$rig/$arm/source"
    wheel="$rig/$arm/wheels"
    mkdir -p "$src" "$wheel"
    python -m venv "$rig/$arm/venv"
    py="$rig/$arm/venv/bin/python"
    "$py" -m pip install -q --no-deps --require-hashes -r "$root/locks/build.txt"
    "$py" -m pip install -q --no-deps --no-build-isolation --require-hashes -r "$root/locks/runtime.txt" -r "$root/locks/server.txt"
    if [[ $arm == upstream ]]; then
        "$py" -m pip download --no-deps --index-url https://pypi.org/simple --only-binary=:all: --require-hashes -r "$root/bench/full_receipt_detail/upstream.lock" -d "$wheel"
    else
        if [[ $arm == control ]]; then
            sha=144e0ea3c7ee97170b113f4a35c777376ce985e1
        elif [[ $arm == previous ]]; then
            sha=61979cd794cfe5795d62fcbb3a5cda1549f105c1
        else
            sha=419d1e6d0644de0fa85feab86f302b3ed15ed43c
        fi
        git -C "$root" archive "$sha" | tar -xf - -C "$src"
        "$py" -m pip wheel -q --no-deps --no-index --no-build-isolation -w "$wheel" "$src"
    fi
    "$py" -m pip install -q --no-deps --no-index "$wheel"/*.whl
    "$py" -m pip check
done
