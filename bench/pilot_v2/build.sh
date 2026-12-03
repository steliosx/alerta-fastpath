#!/usr/bin/env bash
set -euo pipefail
product=bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c
fixture=57f8ef8b1da6a9a11a818c750356c7e4d2f17a77
destination=${1:?empty private output directory}
mkdir -p "$destination"/{source,receipt-fixture,download}
repo=$(git rev-parse --show-toplevel)
git archive "$product" | tar -xf - -C "$destination/source"
git archive "$fixture" bench/full_receipt_detail/run.py sql/receipt-detail-indexes.sql | tar -xf - -C "$destination/receipt-fixture"
cmp "$destination/source/sql/receipt-detail-indexes.sql" "$destination/receipt-fixture/sql/receipt-detail-indexes.sql"
python3.12 -m venv "$destination/venv"
py="$destination/venv/bin/python"
"$py" -m pip install --require-hashes --no-deps -r "$destination/source/locks/build.txt"
"$py" -m pip install --require-hashes --no-deps --no-build-isolation -r "$destination/source/locks/runtime.txt" -r "$destination/source/locks/server.txt"
export SOURCE_DATE_EPOCH=1796256000
"$py" -m pip wheel --no-build-isolation --no-index --no-deps --wheel-dir "$destination/download" "$destination/source"
wheels=("$destination"/download/*.whl)
[[ ${#wheels[@]} == 1 ]]
"$py" -m pip install --no-deps --no-index "${wheels[0]}"
"$py" -m pip check
(cd "$destination/download" && sha256sum ./*.whl > SHA256SUMS)
expected=3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef
printf '%s  %s\n' "$expected" "${wheels[0]}" | sha256sum --check --status
test "$(stat -c %s "${wheels[0]}")" -eq 214087
for profile in libc-C-default libc-UTF8-default libc-UTF8-C-columns icu-en-US-default icu-en-US-C-columns; do
    echo "Qualifying $profile" >&2
    "$py" -I "$repo/bench/pilot_v2/qualify.py" --disposable-local --rig "$destination" --locale-profile "$profile" > "$destination/download/$profile.json"
done
