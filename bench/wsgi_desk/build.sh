#!/usr/bin/env bash
set -euo pipefail
destination=${1:?temporary build directory}
order=${2:?forward or reverse}
source=bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c
mkdir -p "$destination"/{source,dist}
git archive "$source" | tar -xf - -C "$destination/source"
python3.12 -m venv "$destination/venv"
py="$destination/venv/bin/python"
"$py" -m pip install --require-hashes --no-deps -r "$destination/source/locks/build.txt"
"$py" -m pip install --require-hashes --no-deps --no-build-isolation -r "$destination/source/locks/runtime.txt" -r "$destination/source/locks/server.txt"
SOURCE_DATE_EPOCH=1796256000 "$py" -m pip wheel --no-index --no-deps --no-build-isolation --wheel-dir "$destination/dist" "$destination/source"
wheel="$destination/dist/alerta_fastpath-9.1.0+fastpath.1-py3-none-any.whl"
echo "3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef  $wheel" | sha256sum -c -
"$py" -m pip install --no-deps --no-index "$wheel"
"$py" -m pip check
echo 'uwsgi==2.0.31 --hash=sha256:e8f8b350ccc106ff93a65247b9136f529c14bf96b936ac5b264c6ff9d0c76257' > "$destination/uwsgi.txt"
"$py" -m pip install --no-build-isolation --no-deps --require-hashes -r "$destination/uwsgi.txt"
"$py" -I bench/wsgi_desk/run.py --disposable-local --order "$order" --source "$destination/source" > "$destination/result.json"
