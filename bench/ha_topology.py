"""Owned loopback processes for the Fastpath two-data-site switchover trial."""

from base64 import b64encode
from contextlib import ExitStack, closing
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import time

import psycopg2

from pool_matrix import command, daemon, row_id, seed_sql
from site_placement import delayed_tcp

SITES = ("a", "b")
VOTERS = (*SITES, "c")
USER = "desk@example.invalid"
ROOT = Path(__file__).resolve().parents[1]
HOST = "127.0.0.1"


def address(port):
    return f"{HOST}:{port}"


def allocate_ports():
    keys = [(site, role) for site in VOTERS for role in ("dcs", "peer")]
    keys += [(site, role) for site in SITES for role in
             ("pg", "rest", "writer", "pool", "desk", "app1", "app2")]
    with ExitStack() as leases:
        ports = {}
        for key in keys:
            sock = leases.enter_context(socket.socket())
            sock.bind((HOST, 0))
            ports[key] = sock.getsockname()[1]
        return ports


def http(port, method, path, payload=None, auth=None, timeout=3):
    conn = HTTPConnection(HOST, port, timeout=timeout)
    try:
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if auth:
            headers["Authorization"] = auth
        conn.request(method, path, None if payload is None else json.dumps(payload), headers)
        response = conn.getresponse()
        body = response.read()
        try:
            data = json.loads(body)
        except (ValueError, UnicodeError):
            data = None
        return response.status, data, response.getheader("X-Fastpath-App")
    finally:
        conn.close()


def until(check, label, seconds=60, processes=()):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if any(proc.poll() is not None for proc in processes):
            raise RuntimeError(f"Lab process exited while waiting for {label}")
        try:
            result = check()
            if result:
                return result
        except (OSError, HTTPException, psycopg2.OperationalError):
            pass
        time.sleep(.15)
    raise RuntimeError(f"Timed out waiting for {label}")


def haproxy_config(site, ports, remote, app_check_ms=2000, app_probe="keep-alive", app_ready="/_lab_ready", reserve_workers=False):
    app_check = (f"option httpchk GET {app_ready}" if app_probe == "close" else
                 f"option httpchk\n    http-check send meth GET uri {app_ready} ver HTTP/1.1 "
                 "hdr Host fastpath hdr Connection keep-alive")
    def endpoint(other, kind):
        return address((ports if site == other else remote)[other, kind])

    lines = ["""global
    maxconn 128
    nbthread 1
defaults
    mode tcp
    timeout connect 2s
    timeout client 10s
    timeout server 10s
    timeout check 2s""",
             f"frontend writer\n    bind {address(ports[site, 'writer'])}\n    default_backend writable",
             """backend writable
    option httpchk
    http-check send meth GET uri /primary ver HTTP/1.1 hdr Host patroni
    http-check expect status 200
    default-server inter 500ms fall 2 rise 2 init-state fully-down on-marked-down shutdown-sessions"""]
    for other in SITES:
        rest = (ports if site == other else remote)[other, "rest"]
        lines.append(f"    server {other} {endpoint(other, 'pg')} check port {rest}")
    lines.extend([f"frontend desk\n    mode http\n    bind {address(ports[site, 'desk'])}",
                  """    acl writer_a str(writable/a),srv_is_up -m bool
    acl writer_b str(writable/b),srv_is_up -m bool
    http-request return status 503 if writer_a writer_b
    http-request return status 503 unless writer_a or writer_b"""])
    groups = {"apps": ("app1", "app2")}
    if reserve_workers:
        groups = {"apps": ("app1",), "senders": ("app2",)}
        lines.extend(["    acl is_sender path_beg /webhooks/", "    use_backend senders_a if is_sender writer_a",
                      "    use_backend senders_b if is_sender writer_b"])
    lines.extend(["    use_backend apps_a if writer_a", "    default_backend apps_b"])
    for other, prefix, slots in ((s, name, slots) for s in SITES for name, slots in groups.items()):
        lines.extend([f"backend {prefix}_{other}", f"""    mode http
    balance roundrobin
    {app_check}
    http-check expect status 200
    default-server inter {app_check_ms}ms fall 2 rise 2 init-state fully-down"""])
        for slot in slots:
            lines.append(f"    server {slot} {endpoint(other, slot)} check")
    return "\n".join(lines) + "\n"


class Topology:
    def __init__(self, directory, args, *, reserve_workers=False, inbound_profile=None,
                 application_root=ROOT, key_duration=3600):
        if not 300 <= key_duration <= 14400:
            raise ValueError("Disposable API key lifetime must be bounded to four hours")
        self.application_root = application_root
        self.key_duration = str(key_duration)
        self.reserve_workers = reserve_workers
        self.inbound_profile = inbound_profile
        self.root = directory
        self.args = args
        self.ports = allocate_ports()
        self.scope = "fp-ha-" + secrets.token_hex(8)
        self.secret = {name: secrets.token_hex(24) for name in ("pg", "api", "rest", "app", "wal")}
        self.env = {k: v for k, v in os.environ.items()
                    if k in ("PATH", "LANG", "LC_ALL", "LD_LIBRARY_PATH", "TZ")}
        self.env["HOME"] = str(directory)
        self.procs = []
        self.rest_auth = "Basic " + b64encode(f"lab:{self.secret['rest']}".encode()).decode()

    def run(self, stack, name, argv, env=None):
        proc = stack.enter_context(daemon(list(map(str, argv)), self.env if env is None else env,
                                          self.root, self.root / f"{name}.log"))
        self.procs.append(proc)
        return proc

    def wal_relay(self, stack, site):
        return stack.enter_context(delayed_tcp(self.ports[site, "pg"], self.args.rtt_ms))

    def role(self, site, role):
        return http(self.ports[site, "rest"], "GET", "/" + role)[0] == 200

    def sql(self, site, query, params=None, db="fastpath"):
        with closing(psycopg2.connect(host=HOST, port=self.ports[site, "pg"], dbname=db, user="postgres",
                                     password=self.secret["pg"], connect_timeout=2,
                                     options="-c statement_timeout=2500",
                                     application_name="fastpath-ha-observer")) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(query, params)
                return cur.fetchall() if cur.description else []

    def voters(self):
        members = []
        for site in VOTERS:
            port = self.ports[site, "dcs"]
            status, data, _ = http(port, "GET", "/health")
            if status != 200 or str((data or {}).get("health")).lower() != "true":
                return []
            status, data, _ = http(port, "POST", "/v3/cluster/member/list", {})
            if status != 200 or not data:
                return []
            names = sorted(member.get("name", "") for member in data.get("members", [])
                           if not member.get("isLearner", False))
            if names != list(VOTERS):
                return []
            members.append((data["header"]["cluster_id"], names))
        return list(VOTERS) if len({cluster for cluster, _ in members}) == 1 else []

    def stop_pg(self, site):
        directory = self.root / ("pg-" + site)
        if (directory / "postmaster.pid").exists():
            subprocess.run([str(self.args.pg_bin / "pg_ctl"), "-D", str(directory), "-w", "-t", "12",
                            "-m", "immediate", "stop"], capture_output=True, timeout=15, check=True)

    def start_cluster(self, stack):
        # PostgreSQL packagers may ship pg_isready in a separate client package.
        ready = self.args.pg_bin / "pg_isready"
        if not ready.is_file():
            ready = shutil.which("pg_isready")
            if not ready:
                raise RuntimeError("PostgreSQL's pg_isready client is required by Patroni")
        remote = {(site, kind): stack.enter_context(delayed_tcp(self.ports[site, kind], self.args.rtt_ms))
                  for site in SITES for kind in ("pg", "rest", "app1", "app2")}
        peer = {site: stack.enter_context(delayed_tcp(self.ports[site, "peer"], self.args.rtt_ms))
                for site in VOTERS}
        wal = {site: self.wal_relay(stack, site) for site in SITES}
        membership = ",".join(f"{site}=http://{address(peer[site])}" for site in VOTERS)
        for site in VOTERS:
            endpoint = "http://" + address(self.ports[site, "dcs"])
            self.run(stack, "etcd-" + site, [self.args.etcd, "--name", site, "--data-dir", self.root / ("etcd-" + site),
                     "--listen-peer-urls", "http://" + address(self.ports[site, "peer"]),
                     "--initial-advertise-peer-urls", "http://" + address(peer[site]),
                     "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
                     "--initial-cluster-token", self.scope, "--initial-cluster", membership, "--log-level", "warn"])
        until(self.voters, "three voting etcd members in the same cluster", processes=self.procs)
        for site, initial_role in zip(SITES, ("primary", "replica")):
            config = {
                "name": site, "scope": self.scope,
                "etcd3": {"hosts": address(self.ports[site, "dcs"]), "use_proxies": True},
                "restapi": {"listen": address(self.ports[site, "rest"]), "connect_address": address(self.ports[site, "rest"]),
                            "authentication": {"username": "lab", "password": self.secret["rest"]}},
                "bootstrap": {"dcs": {"ttl": 20, "loop_wait": 3, "retry_timeout": 4, "synchronous_mode": False,
                              "maximum_lag_on_failover": 1048576, "check_timeline": True,
                              "postgresql": {"use_pg_rewind": True, "use_slots": True,
                                             "parameters": {"shared_buffers": "32MB", "max_connections": 40}}},
                              "initdb": ["data-checksums", {"locale": "C"}, {"encoding": "UTF8"}],
                              "pg_hba": ["local all all trust", "host replication replicator 127.0.0.1/32 scram-sha-256",
                                         "host all all 127.0.0.1/32 scram-sha-256"]},
                "postgresql": {"listen": address(self.ports[site, "pg"]), "connect_address": address(wal[site]),
                               "bin_dir": str(self.args.pg_bin), "bin_name": {"pg_isready": str(ready)},
                               "data_dir": str(self.root / ("pg-" + site)), "pgpass": str(self.root / ("pgpass-" + site)),
                               "parameters": {"unix_socket_directories": str(self.root)},
                               "authentication": {"superuser": {"username": "postgres", "password": self.secret["pg"]},
                                                  "replication": {"username": "replicator", "password": self.secret["wal"]}}},
                "watchdog": {"mode": "off"}}
            path = self.root / f"patroni-{site}.json"
            path.write_text(json.dumps(config))
            stack.callback(self.stop_pg, site)
            self.run(stack, "patroni-" + site, [self.args.patroni, path])
            until(lambda: self.role(site, initial_role), f"{site} to become {initial_role}", 90, self.procs)
        for site in SITES:
            path = self.root / f"haproxy-{site}.cfg"
            path.write_text(haproxy_config(site, self.ports, remote, self.args.app_check_ms,
                                           self.args.app_probe, "/management/gtg", self.reserve_workers))
            self.run(stack, "haproxy-" + site, [self.args.haproxy, "-db", "-f", path])
        # Measure the actual observer-to-remote REST relay independently of its direct endpoint.
        probe = lambda port: http(port, "GET", "/primary")[0]
        latencies = {}
        for label, port in (("local", self.ports["a", "rest"]), ("remote", remote["a", "rest"])):
            values = []
            for _ in range(5):
                then = time.monotonic()
                if probe(port) != 200:
                    raise RuntimeError("Calibration lost the primary")
                values.append((time.monotonic() - then) * 1000)
            latencies[label] = sorted(values)[2]
        delta = latencies["remote"] - latencies["local"]
        if abs(delta - self.args.rtt_ms) > max(15, self.args.rtt_ms * .3):
            raise RuntimeError(f"Injected WAN round trip calibration differs from target: {delta:.1f} ms")
        return latencies

    def start_apps(self, stack, arm, rows):
        self.sql("a", "CREATE ROLE fp_app LOGIN CONNECTION LIMIT 4 PASSWORD %s", (self.secret["app"],), "postgres")
        self.sql("a", "CREATE DATABASE fastpath OWNER fp_app", db="postgres")
        conf = self.root / "conf.py"
        conf.write_text(f"""import os
AUTH_REQUIRED = True
ALLOW_READONLY = False
SIGNUP_ENABLED = False
DEBUG = False
ADMIN_USERS = [{USER!r}]
FASTPATH_POOL_SIZE = int(os.getenv('LAB_POOL_SIZE', 0))
FASTPATH_POOL_TIMEOUT = 3
""")
        if self.inbound_profile:
            with conf.open("a") as handle:
                handle.write(f"FASTPATH_INBOUND_PROFILES = {self.inbound_profile!r}\nCUSTOMER_VIEWS = True\n")
        (self.root / "lab_app.py").write_text("""import os
from pathlib import Path
import alerta
from alerta.fastpath import create_app as factory

def create_app():
    if Path(alerta.__file__).resolve().parent != Path(os.environ['PYTHONPATH']) / 'alerta':
        raise RuntimeError('Incorrect application checkout')
    app = factory()
    pool = app.extensions['alerta.postgres'].pool
    if (pool.size if pool else 0) != int(os.environ['LAB_POOL_SIZE']):
        raise RuntimeError('Incorrect pool size')
    app.add_url_rule('/_lab_ready', 'lab_ready', lambda: 'ready')
    @app.after_request
    def identify(response):
        response.headers['X-Fastpath-App'] = os.environ['LAB_APP']
        return response
    return app
""")
        env = dict(self.env, PYTHONPATH=str(self.application_root), PYTHONNOUSERSITE="1", PGUSER="fp_app", PGPASSWORD=self.secret["app"],
                   SECRET_KEY=self.secret["api"], ALERTA_SVR_CONF_FILE=str(conf), PGCONNECT_TIMEOUT="2",
                   DATABASE_URL=f"postgresql://{address(self.ports['a', 'pg'])}/fastpath?sslmode=disable")
        key = command([str(Path(sys.executable).parent / "alertad"), "key", "--username", USER, "--scope", "read:alerts",
                       "--scope", "write:alerts", "--customer", "west", "--duration", self.key_duration], env, self.root)
        self.sender_keys = {}
        if self.inbound_profile:
            for customer in ("west", "east"):
                token = command([str(Path(sys.executable).parent / "alertad"), "key", "--force", "--username", USER,
                                 "--scope", "write:webhooks", "--scope", "read:alerts", "--customer", customer,
                                 "--duration", self.key_duration], env, self.root)
                if len(token) != 40:
                    raise RuntimeError("Sender key bootstrap failed")
                self.sender_keys[customer] = token
        if len(key) != 40:
            raise RuntimeError("Scoped key bootstrap failed")
        # The Fastpath schema can already have the lookup index. No extra index is part of this trial.
        self.sql("a", seed_sql(rows, lookup_index=False))
        self.sql("a", "UPDATE alerts SET customer=CASE WHEN id=%s THEN 'east' ELSE 'west' END, severity='major', "
                 "history=ARRAY[ROW(id,event,'major','open',value,'seed','status',create_time,'fixture',timeout)::history]",
                 (row_id(rows),))
        self.sql("a", "ANALYZE alerts")
        if arm == "pgbouncer":
            auth = self.root / "users"
            auth.write_text(f'"fp_app" "{self.secret["app"]}"\n')
            for site in SITES:
                config = self.root / f"pgbouncer-{site}.ini"
                target = f"host={HOST} port={self.ports[site, 'writer']} dbname=fastpath"
                aliases = (f"fastpath = {target}" if not self.reserve_workers else
                           f"fp_desk = {target} pool_size=1 max_db_connections=1\n"
                           f"fp_sender = {target} pool_size=1 max_db_connections=1")
                config.write_text(f"""[databases]
{aliases}
[pgbouncer]
listen_addr = {HOST}
listen_port = {self.ports[site, 'pool']}
unix_socket_dir =
auth_type = scram-sha-256
auth_file = {auth}
{"stats_users = fp_app" if self.inbound_profile else ""}
pool_mode = transaction
default_pool_size = 2
max_db_connections = 2
reserve_pool_size = 0
max_client_conn = 24
server_login_retry = 1
query_wait_timeout = 3
""")
                self.run(stack, "pgbouncer-" + site, [self.args.pgbouncer, config])
        for site in SITES:
            port = self.ports[site, "pool" if arm == "pgbouncer" else "writer"]
            for slot in ("app1", "app2"):
                appport = self.ports[site, slot]
                instance = site + "-" + slot
                database = ("fp_desk" if slot == "app1" else "fp_sender") if (
                    arm == "pgbouncer" and self.reserve_workers) else "fastpath"
                app_env = dict(env, LAB_POOL_SIZE="0" if arm == "pgbouncer" else "1", LAB_APP=instance,
                               DATABASE_URL=f"postgresql://{address(port)}/{database}?sslmode=disable")
                self.run(stack, instance, [Path(sys.executable).parent / "gunicorn", "--no-control-socket", "--workers", "1", "--threads", "2",
                         "--bind", address(appport), "lab_app:create_app()"], app_env)
                until(lambda: http(appport, "GET", "/_lab_ready")[2] == instance, instance, 35, self.procs)
        return key
