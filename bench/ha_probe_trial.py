"""Isolate HAProxy readiness probes and Gunicorn connection drain on the HA trial's HTTP path."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time

from ha_topology import HOST, ROOT, SITES, address, allocate_ports, haproxy_config, http, until
from operator_shift import distribution
from pool_matrix import daemon
from site_placement import delayed_tcp


@contextmanager
def simulated_role(port, site, writers):
    class Role(BaseHTTPRequestHandler):
        def do_GET(self):
            ok = self.path == "/primary" and site in writers
            self.send_response(200 if ok else 503)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer((HOST, port), Role) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield
        finally:
            server.shutdown()
            worker.join(3)


# Synthetic WSGI response mirrors the real app's required readiness and records slow
# graceful closes in the pinned Gunicorn worker without changing its socket policy.
APP = """
import os, time
from pathlib import Path
from gunicorn import util
instance = os.environ['INSTANCE']
close_graceful = util.close_graceful

def measured_close(sock, *args, **kw):
    start = time.monotonic()
    try:
        return close_graceful(sock, *args, **kw)
    finally:
        elapsed = (time.monotonic() - start) * 1000
        if elapsed >= 100:
            with open(instance + '.drains', 'a') as f:
                print(round(elapsed, 3), file=f)
util.close_graceful = measured_close

def app(environ, start):
    probe = environ['PATH_INFO'] == '/_lab_ready'
    ok = not probe or not Path(instance + '.unready').exists()
    data = b'ready' if ok else b'not ready'
    start('200 OK' if ok else '503 Service Unavailable',
          [('Content-Type','text/plain'),('Content-Length',str(len(data))),('X-Fastpath-App',instance)])
    return [data]
"""


def percentiles(values):
    result = distribution([t / 1000 for t in values])
    if len(values) < 100:
        result.pop("p99", None)
    if len(values) < 20:
        result.pop("p95", None)
    return result


def run(directory, haproxy, mode, args):
    ports = allocate_ports()
    writers = {"a"}
    env = dict(PATH=os.environ["PATH"], HOME=str(directory), PYTHONPATH=str(directory))
    (directory / "probe_app.py").write_text(APP)
    with ExitStack() as stack:
        for site in SITES:
            stack.enter_context(simulated_role(ports[site, "rest"], site, writers))
        remote = {(s, k): stack.enter_context(delayed_tcp(ports[s, k], args.rtt_ms))
                  for s in SITES for k in ("pg", "rest", "app1", "app2")}
        for site in SITES:
            for slot in ("app1", "app2"):
                instance = site + "-" + slot
                proc = stack.enter_context(daemon(
                    [str(Path(sys.executable).parent / "gunicorn"), "--no-control-socket", "--workers", "1",
                     "--threads", "2", "--bind", address(ports[site, slot]), "probe_app:app"],
                    dict(env, INSTANCE=instance), directory, directory / (instance + ".log")))
                until(lambda: http(ports[site, slot], "GET", "/_lab_ready")[2] == instance, instance,
                      processes=[proc])
        for site in SITES:
            cfg = directory / (site + ".cfg")
            cfg.write_text(haproxy_config(site, ports, remote, args.app_check_ms, mode))
            stack.enter_context(daemon([haproxy, "-db", "-f", str(cfg)], env, directory, directory / (site + ".log")))

        def expect(status, prefix=None):
            def probe(site):
                code, _, instance = http(ports[site, "desk"], "GET", "/desk", timeout=6)
                return code == status and (not prefix or (instance or "").startswith(prefix + "-"))
            until(lambda: all(probe(site) for site in SITES), f"{status} from {prefix or 'both ingresses'}", 20)

        expect(200, "a")
        def desk(site):
            series = []
            for _ in range(args.samples):
                start = time.monotonic()
                code, _, instance = http(ports[site, "desk"], "GET", "/desk", timeout=8)
                series.append((time.monotonic() - start) * 1000)
                if code != 200 or not (instance or "").startswith("a-"):
                    raise RuntimeError("Healthy GET took the wrong route")
            return series
        with ThreadPoolExecutor(2) as pool:
            futures = {site: pool.submit(desk, site) for site in SITES}
            observations = {s: f.result() for s, f in futures.items()}
        drains = {f.stem: list(map(float, f.read_text().splitlines())) for f in directory.glob("*.drains")}
        # An alive worker with failing readiness must be removed. Also verify both
        # ambiguous writer states reject requests and B can subsequently take over.
        for n in ("a-app1", "a-app2"):
            (directory / (n + ".unready")).touch()
        expect(503)
        for n in ("a-app1", "a-app2"):
            (directory / (n + ".unready")).unlink()
        expect(200, "a")
        writers.add("b")
        expect(503)
        writers.clear()
        # Wait at least two role-check intervals so both-down is independently observed.
        time.sleep(1.5)
        expect(503)
        writers.add("b")
        expect(200, "b")
        return {"probe": mode, "health_and_role_checks": "PASS", "healthy_get_ms": observations,
                "slow_graceful_closes_ms": drains,
                "latency_ms": {s: percentiles(values) for s, values in observations.items()}}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--disposable-local", action="store_true", required=True)
    p.add_argument("--haproxy", default=shutil.which("haproxy"), required=not shutil.which("haproxy"))
    p.add_argument("--samples", type=int, default=12)
    p.add_argument("--rtt-ms", type=int, default=50)
    p.add_argument("--app-check-ms", type=int, default=2000)
    p.add_argument("--repeat", type=int, choices=(1, 2), default=2)
    args = p.parse_args()
    if not (1 <= args.samples <= 1000 and 0 <= args.rtt_ms <= 150 and 250 <= args.app_check_ms <= 10000):
        p.error("invalid sample count, delay or application readiness interval")
    import gunicorn
    output = dict(source=subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip(),
                  gunicorn=gunicorn.__version__,
                  haproxy=subprocess.check_output([args.haproxy, "-v"], text=True).splitlines()[0],
                  rtt_ms=args.rtt_ms, app_check_ms=args.app_check_ms, samples=args.samples, arms=[])
    order = ["close", "keep-alive"] if args.repeat == 1 else ["close", "keep-alive", "keep-alive", "close"]
    for mode in order:
        with tempfile.TemporaryDirectory(prefix="fp-probe-") as work:
            output["arms"].append(run(Path(work), args.haproxy, mode, args))
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
