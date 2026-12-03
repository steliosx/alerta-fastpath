"""Exercise authenticated Fastpath reads and writes on disposable local PostgreSQL clones."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
from hashlib import md5
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.parse import urlencode
from uuid import UUID

from duplicate_ingest import Failure, make_fixture, metrics, run_target, transport

ROOT = Path(__file__).resolve().parents[1]
BASE = "317457e5d530a49e02811e50101fc9eb5123ed30"
ARMS = ("before", "direct", "pgbouncer", "native")
CLIENTS = 8
DB_PORT = 17432  # Unix socket in a new private directory for each invocation
POOL_PORT = 17433


def db_url(name, directory, port=DB_PORT):
    return f"postgresql:///{name}?" + urlencode({"host": str(directory), "port": port})


def command(args, env, cwd, timeout=90, **kwargs):
    return subprocess.run(
        args, cwd=cwd, env=env, check=True, text=True, capture_output=True, timeout=timeout, **kwargs
    ).stdout.strip()


@contextmanager
def daemon(args, env, cwd, logfile, pass_fds=()):
    with open(logfile, "wb") as log:
        proc = subprocess.Popen(
            args, cwd=cwd, env=env, stdout=log, stderr=log, start_new_session=True, pass_fds=pass_fds
        )
        try:
            yield proc
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()


def wait_ready(proc, probe):
    for _ in range(100):
        if proc.poll() is not None:
            raise RuntimeError("Lab process exited before readiness")
        try:
            if probe():
                return
        except (OSError, subprocess.SubprocessError, RuntimeError, Failure):
            pass
        time.sleep(0.1)
    raise RuntimeError("Lab service did not become ready")


def seed_sql(rows, *, resource="'node-' || i", customer="NULL::text", last_receive_time="t"):
    return f"""
    INSERT INTO alerts(id,resource,event,environment,severity,correlate,status,service,
        "group",value,text,tags,attributes,origin,type,create_time,timeout,duplicate_count,
        repeat,previous_severity,trend_indication,receive_time,last_receive_id,last_receive_time,
        update_time,history,customer)
    SELECT id, {resource}, 'Capacity', 'Production',
        CASE WHEN i%100=0 THEN 'critical' ELSE 'normal' END, '{{}}','open',ARRAY['Monitoring'],
        'lab','1','synthetic fixture','{{}}','{{}}','pool-lab','exceptionAlert',t,86400,0,
        false,'normal','noChange',t,id,{last_receive_time},t,'{{}}',{customer}
    FROM (SELECT i, md5('pool-'||i)::uuid::text AS id,
          timestamp '2025-01-01' + i*interval '1 second' AS t
          FROM generate_series(1,{rows}) AS i) s;
    CREATE INDEX alerts_id_pattern ON alerts (id text_pattern_ops);"""


def row_id(i):
    return str(UUID(md5(f"pool-{i}".encode(), usedforsecurity=False).hexdigest()))


def read_trial(request, path, validate, n):
    def once(_):
        start = time.perf_counter()
        status, body = request("GET", path)
        latency = time.perf_counter() - start
        if (
            status != 200
            or not isinstance(body, dict)
            or body.get("status") != "ok"
            or not validate(body)
        ):
            raise RuntimeError(f"Readback failed for {path} (HTTP {status})")
        return latency

    with ThreadPoolExecutor(CLIENTS) as workers:
        list(workers.map(once, range(CLIENTS)))
        start = time.perf_counter()
        samples = list(workers.map(once, range(n)))
        return metrics(samples, time.perf_counter() - start)


def read_cases(rows):
    totals = {"critical": rows // 100, "normal": rows - rows // 100}

    def counts(body):
        return (
            body["total"] == rows
            and body["severityCounts"] == totals
            and body["statusCounts"] == {"open": rows}
        )

    def ids(body):
        return [row["id"] for row in body["alerts"]]

    recent = [row_id(i) for i in range(rows, rows - 10, -1)]
    critical = [row_id(i) for i in range(rows - rows % 100, 0, -100)][:10]
    query = urlencode(
        {
            "page-size": 10,
            "sort-by": "lastReceiveTime",
            "q": "event:Capacity AND environment:Production AND severity:critical",
        }
    )
    return (
        ("detail", "/alert/" + row_id(rows), lambda b: b["alert"]["id"] == row_id(rows)),
        ("count", "/alerts/count", counts),
        (
            "list",
            "/alerts?page-size=10&sort-by=lastReceiveTime",
            lambda b: counts(b) and ids(b) == recent,
        ),
        (
            "search",
            "/alerts?" + query,
            lambda b: b["total"] == rows // 100
            and ids(b) == critical
            and b["severityCounts"] == {"critical": rows // 100},
        ),
    )


def lifecycle_trial(request, writes, sql):
    """Exercise a distinct resource per client operation, then check durable state."""

    def operation(phase, index):
        original = row_id(-2 * index)
        current = row_id(-2 * index - 1)
        payload = dict(
            resource=f"lifecycle-{index}",
            event="SyntheticLifecycle",
            service=["Benchmark"],
            environment="Development",
            severity="major",
            id=original,
        )
        method, path = "POST", "/alert"
        if phase == "correlate":
            payload.update(id=current, severity="critical")
        elif phase == "acknowledge":
            method, path, payload = "PUT", f"/alert/{original}/status", {"status": "ack"}
        start = time.perf_counter()
        status, response = request(method, path, json.dumps(payload).encode())
        elapsed = time.perf_counter() - start
        if status != (200 if method == "PUT" else 201) or response.get("status") != "ok":
            raise RuntimeError(f"{phase} failed with HTTP {status}")
        if method == "POST":
            alert = response["alert"]
            if (
                alert["id"] != original
                or alert["duplicateCount"] != 0
                or alert["lastReceiveId"] != payload["id"]
                or alert["severity"] != payload["severity"]
            ):
                raise RuntimeError(f"{phase} returned inconsistent alert data")
            if phase == "correlate" and alert["previousSeverity"] != "major":
                raise RuntimeError("Correlation lost the previous severity")
        return elapsed

    result = {}
    with ThreadPoolExecutor(CLIENTS) as workers:
        for phase in ("create", "correlate", "acknowledge"):

            def execute(index):
                return operation(phase, index)

            list(workers.map(execute, range(1, CLIENTS + 1)))
            start = time.perf_counter()
            samples = list(workers.map(execute, range(CLIENTS + 1, CLIENTS + writes + 1)))
            result[phase] = metrics(samples, time.perf_counter() - start)
    verified = sql(
        "sample",
        """SELECT count(*), count(*) FILTER (
        WHERE status='ack' AND severity='critical' AND previous_severity='major'
        AND duplicate_count=0 AND id <> last_receive_id)
        FROM alerts WHERE event='SyntheticLifecycle'""",
    )
    if verified != f"{writes + CLIENTS}|{writes + CLIENTS}":
        raise RuntimeError("Persisted lifecycle counts or state differ")
    return result


def app_trial(arm, lab, env, key, rows, reads, writes, fixtures, sql):
    directory = lab / ("baseline" if arm == "before" else "candidate")
    port = POOL_PORT if arm == "pgbouncer" else DB_PORT
    app_env = dict(
        env,
        PYTHONPATH=str(directory),
        LAB_CHECKOUT=str(directory),
        LAB_ARM=arm,
        DATABASE_URL=db_url("sample", lab, port),
        LAB_POOL_SIZE=str(CLIENTS if arm == "native" else 0),
    )
    gunicorn = str(Path(sys.executable).parent / "gunicorn")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(128)
        http_port = listener.getsockname()[1]
        args = [
            gunicorn,
            "--workers",
            "1",
            "--threads",
            str(CLIENTS),
            "--bind",
            "fd://" + str(listener.fileno()),
            "lab_app:create_app()",
        ]
        request = transport(http_port, "", key)
        with daemon(args, app_env, lab, lab / "gunicorn.log", (listener.fileno(),)) as proc:
            wait_ready(proc, lambda: request("GET", "/alerts/count")[0] == 200)
            stats = lambda: int(
                sql("postgres", "SELECT sessions FROM pg_stat_database WHERE datname='sample'")
            )
            start_sessions = stats()
            results = {
                name: read_trial(request, path, validate, reads)
                for name, path, validate in read_cases(rows)
            }
            duplicates = run_target(request, fixtures, 2)
            if not duplicates["passed"] or duplicates["accepted_measured"] != writes:
                # Only emit aggregate statuses and exception class names. Raw
                # service logs can contain synthetic credentials and SQL values.
                log = (lab / "gunicorn.log").read_text(errors="replace")
                errors = sorted(set(re.findall(r"^([\w.]+(?:Error|Violation|Failure)):", log, re.M)))
                raise RuntimeError(
                    f"{arm} duplicate validation failed in {duplicates['phase']}: "
                    f"{duplicates['http_statuses']} {duplicates['error_counts']} {errors}"
                )
            results["duplicate"] = duplicates["metrics"]
            results.update(lifecycle_trial(request, writes, sql))
            db_rows = sql(
                "sample",
                """SELECT count(*) || ',' || sum(duplicate_count)
                FROM alerts WHERE event='SyntheticDuplicate'""",
            )
            if db_rows != f"{CLIENTS},{writes + 2 * CLIENTS}":
                raise RuntimeError("Independent SQL duplicate reconciliation failed")
        # PostgreSQL flushes session stats when client backends exit. PgBouncer backends
        # can remain idle; their final stats are not suitable as a per-request counter.
        return dict(
            arm=arm,
            routes=results,
            persisted=[CLIENTS, writes + 2 * CLIENTS],
            db_sessions_observed=stats() - start_sessions,
        )


def matrix(lab, args, experiment=None, baseline=BASE, *, fixture=seed_sql, fixture_timeout=90):
    pgdir = Path(
        os.environ.get("FASTPATH_PG_BINDIR")
        or subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
    )
    pgb = shutil.which("pgbouncer")
    if not pgb:
        raise RuntimeError("pgbouncer must be on PATH")
    env = {
        k: v
        for k, v in os.environ.items()
        if k in ("PATH", "HOME", "LANG", "LC_ALL", "LD_LIBRARY_PATH", "TZ")
    }
    secret = secrets.token_hex(32)
    # Gunicorn loads this file from its working directory. Verify the imported
    # package and the effective engine before accepting traffic for any arm.
    (lab / "lab_app.py").write_text("""import os
from pathlib import Path
import alerta
from alerta.fastpath import create_app as factory

def create_app():
    if Path(alerta.__file__).resolve().parent != Path(os.environ['LAB_CHECKOUT']) / 'alerta':
        raise RuntimeError('Wrong application source')
    app = factory()
    if os.environ['LAB_ARM'] != 'before':
        pool = app.extensions['alerta.postgres'].pool
        if (pool.size if pool else 0) != int(os.environ['LAB_POOL_SIZE']):
            raise RuntimeError('Wrong effective native pool size')
    return app
""")
    env.update(
        PGUSER="bench",
        PGHOST=str(lab),
        PGPORT=str(DB_PORT),
        PGPASSWORD=secret,
        SECRET_KEY=secrets.token_hex(32),
        ALERTA_SVR_CONF_FILE=str(lab / "conf.py"),
        PYTHONNOUSERSITE="1",
    )

    def cmd(name, *rest, **kw):
        binary = str(pgdir / name)
        if name in ("psql", "createdb", "dropdb") and not Path(binary).is_file():
            binary = shutil.which(name) or binary
        return command([binary, *map(str, rest)], env, lab, **kw)

    def sql(db, statement, timeout=90):
        return cmd("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db, input=statement, timeout=timeout)

    (lab / "pw").write_text(secret + "\n")
    (lab / "conf.py").write_text("""import os
AUTH_REQUIRED = True
ALLOW_READONLY = False
SIGNUP_ENABLED = False
DEBUG = False
ADMIN_USERS = ['bench@example.invalid']
ALLOWED_ENVIRONMENTS = ['Production', 'Development']
FASTPATH_POOL_SIZE = int(os.environ.get('LAB_POOL_SIZE', '0'))
FASTPATH_POOL_TIMEOUT = 4
""")
    init = [
        "--no-locale",
        "--encoding=UTF8",
        "--auth=scram-sha-256",
        "--username=bench",
        "--pwfile",
        lab / "pw",
        "-D",
        lab / "pg",
    ]
    if os.environ.get("FASTPATH_PG_SHAREDIR"):
        init += ["-L", os.environ["FASTPATH_PG_SHAREDIR"]]
    cmd("initdb", *init)
    source = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()
    for directory, commit in (("baseline", baseline), ("candidate", source)):
        destination = lab / directory
        destination.mkdir()
        with open(lab / "source.tar", "wb") as archive:
            subprocess.run(["git", "-C", str(ROOT), "archive", commit, "alerta"], stdout=archive, check=True)
        with tarfile.open(lab / "source.tar") as archive:
            archive.extractall(destination, filter="data")
    (lab / "users").write_text(f'"bench" "{secret}"\n')
    (lab / "bouncer.ini").write_text(f"""[databases]
sample = host={lab} port={DB_PORT} dbname=sample
[pgbouncer]
listen_port = {POOL_PORT}
unix_socket_dir = {lab}
auth_type = scram-sha-256
auth_file = {lab}/users
pool_mode = transaction
default_pool_size = {CLIENTS}
max_db_connections = {CLIENTS}
""")
    cmd(
        "pg_ctl",
        "-D",
        lab / "pg",
        "-l",
        lab / "pg.log",
        "-w",
        "-o",
        f"-h '' -p {DB_PORT} -k {lab} -c max_connections=32 -c shared_buffers=32MB",
        "start",
    )
    results = []
    try:
        cmd("createdb", "seed")
        key = command(
            [
                str(Path(sys.executable).parent / "alertad"),
                "key",
                "--username",
                "bench@example.invalid",
                "--scope",
                "read:alerts",
                "--scope",
                "write:alerts",
                "--duration",
                "3600",
            ],
            dict(env, DATABASE_URL=db_url("seed", lab), PYTHONPATH=str(lab / "candidate")),
            lab,
        )
        if len(key) != 40:
            raise RuntimeError("Expected one disposable key")
        sql("seed", fixture(args.rows), timeout=fixture_timeout)
        sql("seed", "VACUUM ANALYZE alerts")
        if experiment is not None:
            return experiment(lab, env, key, cmd, sql, baseline, source)
        for rep in range(args.repetitions):
            fixtures = [make_fixture(args.writes // CLIENTS, 2) for _ in range(CLIENTS)]
            order = ARMS[rep % len(ARMS) :] + ARMS[: rep % len(ARMS)]
            for arm in order:
                cmd("createdb", "-T", "seed", "sample")
                with ExitStack() as stack:
                    if arm == "pgbouncer":
                        proc = stack.enter_context(
                            daemon([pgb, str(lab / "bouncer.ini")], env, lab, lab / "bouncer.log")
                        )
                        wait_ready(
                            proc,
                            lambda: cmd(
                                "psql", "-XAt", "-p", POOL_PORT, "-d", "sample", "-c", "SELECT 1"
                            )
                            == "1",
                        )
                    row = app_trial(
                        arm, lab, env, key, args.rows, args.reads, args.writes, fixtures, sql
                    )
                results.append(dict(rep=rep, **row))
                cmd("dropdb", "sample")
                print(f"Passed repetition {rep + 1}, {arm}", file=sys.stderr, flush=True)
        report = dict(
            schema=1,
            source=source,
            baseline=BASE,
            postgres=cmd("postgres", "--version"),
            pgbouncer=command([pgb, "--version"], env, lab).splitlines()[0],
            python=platform.python_version(),
            clients=CLIENTS,
            rows=args.rows,
            repetitions=args.repetitions,
            reads=args.reads,
            writes=args.writes,
            results=results,
        )
        if args.index_trial:
            from read_index_trial import run_read_index_trial
            report["read_index_trial"] = run_read_index_trial(cmd, sql, rows=args.rows, source_root=lab / "candidate")
        return report
    finally:
        cmd("pg_ctl", "-D", lab / "pg", "-m", "fast", "-w", "stop")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable-local", action="store_true", required=True)
    parser.add_argument("--index-trial", action="store_true", help="Compare optional listing and search indexes on separate clones")
    parser.add_argument("--rows", type=int, choices=(1000, 100000), default=1000)
    parser.add_argument("--repetitions", type=int, choices=range(1, 5), default=4)
    parser.add_argument("--reads", type=int, choices=(16, 32, 64, 128), default=64)
    parser.add_argument("--writes", type=int, choices=(32, 64, 128, 256), default=128)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="fp-pool-") as directory:
        print(json.dumps(matrix(Path(directory), args), separators=(",", ":")))


if __name__ == "__main__":
    main()
