"""Coordinate an authenticated history trial across two isolated, pre-shaped GitHub runner namespaces."""

import argparse
from contextlib import ExitStack, closing, contextmanager
from hashlib import shake_256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import selectors
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread

from history_projection_http import cluster, create_keys, export_application, unique_fixture, URL_BASE
from history_wan_client import ADDRESS, ASSET_SIZE, SIZES
from pool_matrix import daemon, wait_ready

STOCK = "ed6795f5515b4aee264535214e05400fa332f0e1"
FASTPATH = "b8bd741adaecc9a5a2874ee0d7c83933a8f73173"
SCRIPT = Path(__file__).resolve()
ORACLE = """SELECT json_build_array(a.resource,h.value,h.id) FROM alerts a,
  unnest(a.history[1:100]) h WHERE a.customer='acme' ORDER BY h.update_time DESC LIMIT 1000"""


@contextmanager
def calibration_server():
    data = shake_256(b"public synthetic calibration").digest(ASSET_SIZE)

    class Probe(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            if self.path != "/probe":
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer((ADDRESS, 0), Probe) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join(5)


@contextmanager
def application(lab, arm, source, factory, env, key):
    def healthy():
        with closing(HTTPConnection(ADDRESS, port, timeout=3)) as conn:
            conn.request("GET", "/alerts/count", headers={"Authorization": "Key " + key})
            res = conn.getresponse()
            res.read()
            return res.status == 200

    with socket.socket() as sock:
        sock.bind((ADDRESS, 0))
        sock.listen(16)
        port = sock.getsockname()[1]
        # gthread preserves HTTP/1.1 keep-alive. Both arms use the same worker,
        # two threads, direct PostgreSQL, and only one client request at a time.
        args = [str(Path(sys.executable).parent / "gunicorn"), "--workers", "1",
                "--worker-class", "gthread", "--threads", "2", "--keep-alive", "180",
                "--timeout", "60", "--bind", f"fd://{sock.fileno()}", "lab_app:create_app()"]
        app_env = dict(env, PYTHONPATH=str(source), LAB_SOURCE=str(source), LAB_FACTORY=factory)
        with daemon(args, app_env, lab, lab / f"{arm}.log", (sock.fileno(),)) as proc:
            wait_ready(proc, healthy)
            yield port


def serve(lab, rows, pairs):
    export_application(lab, lab / "shipped", STOCK)
    export_application(lab, lab / "candidate", FASTPATH)
    (lab / "conf.py").write_text(
        f"BASE_URL={URL_BASE!r}\nAUTH_REQUIRED=True\nALLOW_READONLY=False\n"
        "DEBUG=False\nSIGNUP_ENABLED=False\nADMIN_USERS=['bench@example.invalid']\n"
        "FASTPATH_INDEXED_HISTORY=False\nFASTPATH_POOL_SIZE=0\n"
    )
    (lab / "lab_app.py").write_text(
        "import os\nfrom pathlib import Path\nfrom importlib import import_module\nimport alerta\n"
        "def create_app():\n"
        "    if Path(alerta.__file__).resolve().parent != Path(os.environ['LAB_SOURCE']) / 'alerta':\n"
        "        raise RuntimeError('Incorrect application checkout')\n"
        "    return import_module(os.environ['LAB_FACTORY']).create_app()\n")
    with cluster(lab) as (env, sql, version), ExitStack() as stack:
        keys = create_keys(lab, env)
        sql(unique_fixture(rows))
        sql("VACUUM ANALYZE alerts")
        expected = [json.loads(line) for line in sql(ORACLE).splitlines()]
        if len(expected) != max(SIZES):
            raise ValueError("Incorrect tenant fixture")
        scope = dict(all_rows=int(sql("SELECT count(*) FROM alerts")),
                     tenant_rows=int(sql("SELECT count(*) FROM alerts WHERE customer='acme'")),
                     foreign_rows=int(sql("SELECT count(*) FROM alerts WHERE customer='other'")))
        if scope["all_rows"] != rows or min(scope["tenant_rows"], scope["foreign_rows"]) <= 0:
            raise ValueError("Missing tenant isolation control")
        ports = {
            arm: stack.enter_context(application(lab, arm, lab / folder, factory, env, keys["admin"]))
            for arm, folder, factory in (("stock", "shipped", "alerta.app"), ("integrated", "candidate", "alerta.fastpath"))
        }
        cal = stack.enter_context(calibration_server())
        # The one synthetic read key travels across files visible only to the
        # runner's unprivileged account. The report contains only fixture facts.
        (lab / "client.json").write_text(json.dumps(dict(ports=ports, calibration=cal, key=keys["acme"],
                                                         pairs=pairs, expected=expected)))
        print(json.dumps(dict(postgres=version, fixture=scope)), flush=True)
        sys.stdin.readline()


def namespace_cmd(namespace, *args):
    if not re.fullmatch(r"fpwan-(writer|client)-[0-9]+", namespace):
        raise ValueError("Use only the namespaces created by the WAN lab wrapper")
    return ["sudo", "-n", "ip", "netns", "exec", namespace, "setpriv",
            f"--reuid={os.getuid()}", f"--regid={os.getgid()}", "--clear-groups",
            "env", f"HOME={Path.home()}", "LC_ALL=C.UTF-8", "TZ=UTC",
            f"FASTPATH_PG_BINDIR={os.environ['FASTPATH_PG_BINDIR']}", *map(str, args)]


def run(args):
    if os.getuid() == 0 or args.writer.replace("writer", "client") != args.client:
        raise ValueError("The lab requires an unprivileged coordinator and a matching namespace pair")
    with TemporaryDirectory(prefix="fp-wan-") as temp:
        lab = Path(temp)
        writer = subprocess.Popen(namespace_cmd(args.writer, sys.executable, SCRIPT, "--serve", lab,
                                                "--rows", args.rows, "--pairs", args.pairs),
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            with selectors.DefaultSelector() as events:
                events.register(writer.stdout, selectors.EVENT_READ)
                if not events.select(180):
                    raise TimeoutError("Disposable writer did not become ready")
                ready = writer.stdout.readline()
            if not ready:
                raise RuntimeError("Disposable writer exited before reporting readiness")
            info = json.loads(ready)
            client = namespace_cmd(args.client, sys.executable, SCRIPT.with_name("history_wan_client.py"), lab/"client.json")
            result = json.loads(subprocess.check_output(client, text=True, timeout=1200))
        finally:
            writer.stdin.close()
            status = writer.wait(timeout=45)
            writer.stdout.close()
        if status:
            raise RuntimeError("Writer cleanup failed")
    return dict(schema=1, stock=STOCK, integrated=FASTPATH, pairs=args.pairs, rows=args.rows,
                http="HTTP/1.1 plaintext inside isolated veth pair", python=sys.version.split()[0],
                **info, **result)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--serve", type=Path)
    p.add_argument("--writer")
    p.add_argument("--client")
    p.add_argument("--rows", type=int, choices=(1000, 100000), required=True)
    p.add_argument("--pairs", type=int, choices=(3, 20, 30), default=20)
    args = p.parse_args()
    if args.serve:
        serve(args.serve, args.rows, args.pairs)
    elif args.writer and args.client:
        print(json.dumps(run(args), indent=2))
    else:
        p.error("Use the disposable hosted network namespace wrapper")
