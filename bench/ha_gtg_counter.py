"""Gunicorn hook for the private interval lab. Store only worker readiness response codes."""

import os
from pathlib import Path


def post_request(worker, req, environ, resp):
    if environ.get("PATH_INFO") != "/management/gtg":
        return
    instance = os.environ["LAB_APP"]
    if instance not in ("a-app1", "a-app2", "b-app1", "b-app2"):
        raise ValueError("Unexpected private worker identity")
    # One short O_APPEND write per readiness response. Normal desk and sender requests do no I/O here.
    code = str(resp.status).split(maxsplit=1)[0] if resp.status else "closed"
    with (Path(worker.cfg.chdir) / (instance + ".gtg")).open(
        "a", encoding="ascii"
    ) as output:
        output.write(code + "\n")
