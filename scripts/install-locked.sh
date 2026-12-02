#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
python - <<'PY'
import platform
import sys
if sys.prefix == sys.base_prefix:
    sys.exit("Activate a dedicated virtual environment before installing.")
if (sys.implementation.name, sys.version_info[:2], sys.platform, platform.machine()) != ("cpython", (3, 12), "linux", "x86_64"):
    sys.exit("These locks target CPython 3.12 on x86_64 Linux with glibc >= 2.34.")
from importlib.metadata import PackageNotFoundError, distribution
try:
    distribution("alerta-server")
except PackageNotFoundError:
    pass
else:
    sys.exit("Use a fresh virtual environment. The upstream server uses the same alerta package.")
PY
export PIP_DISABLE_PIP_VERSION_CHECK=1
python -m pip install --require-hashes --no-deps -r locks/build.txt
python -m pip install --require-hashes --no-deps --no-build-isolation -r locks/runtime.txt -r locks/server.txt
python -m pip install --no-index --no-deps --no-build-isolation .
python -m pip check
