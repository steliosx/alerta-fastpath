"""Measure the unused alerts.history projection in authenticated GET /alerts/history.

Run with the project's Python and --disposable-local. Only disposable exported
sources and a temporary Unix-socket PostgreSQL database are modified.
"""

import argparse
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from http.client import HTTPConnection
import json
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
from statistics import median
import subprocess
import sys
import tarfile
import tempfile
from time import perf_counter_ns

# Other standalone bench scripts use imports relative to this directory.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from history_trial import compiled_statements, fixture_sql
from pool_matrix import DB_PORT, ROOT, command, daemon, db_url, transport, wait_ready

BACKEND = Path("alerta/database/backends/postgres/base.py")
PROJECTION = 'tags, attributes, origin, customer, history, h.*'
PROJECTED = PROJECTION.replace('history, ', '')
ARMS = ("shipped", "projected")
ROLES = {"admin": "admin_all", "acme": "tenant_acme"}
CASES = [(role, size) for role in ROLES for size in (10, 100, 1000)]
MAX_BODY = 4 * 1024 * 1024
URL_BASE = 'https://history-lab.invalid/'


def remove_projection(text):
    if text.count(PROJECTION) != 1:
        raise ValueError("Expected exactly one history projection in the shipped source or SQL")
    return text.replace(PROJECTION, PROJECTED)


def resolve_commit(commit):
    return subprocess.check_output(["git", "-C", ROOT, "rev-parse", "--verify", f"{commit}^{{commit}}"],
                                   text=True).strip()


def export_application(lab, destination, source):
    destination.mkdir()
    with (lab / "source.tar").open("wb") as stream:
        subprocess.run(["git", "-C", ROOT, "archive", source, "alerta"], check=True, stdout=stream)
    with tarfile.open(lab / "source.tar") as archive:
        archive.extractall(destination, filter="data")


def prepare_sources(lab, commit, candidate_commit=None):
    source = resolve_commit(commit)
    shipped = lab / "shipped"
    export_application(lab, shipped, source)
    projected = lab / "projected"
    shutil.copytree(shipped, projected, symlinks=True)
    target = projected / BACKEND
    expected = remove_projection(target.read_text())
    if candidate_commit:
        changed = subprocess.check_output(
            ["git", "-C", ROOT, "diff", "--name-only", source, candidate_commit, "--", "alerta"],
            text=True).splitlines()
        if changed != [str(BACKEND)]:
            raise ValueError("Candidate package must change only the PostgreSQL history backend")
        candidate_bytes = subprocess.check_output(
            ["git", "-C", ROOT, "show", f"{candidate_commit}:{BACKEND}"])
        if candidate_bytes != expected.encode():
            raise ValueError("Candidate package differs from the isolated history projection")
        target.write_bytes(candidate_bytes)
    else:
        target.write_text(expected)
    emitted = {arm: compiled_statements(lab / arm)["cases"] for arm in ARMS}
    selected = {}
    for role, case in ROLES.items():
        baseline = emitted["shipped"][case]["shipped"]
        if emitted["projected"][case]["shipped"] != remove_projection(baseline):
            raise ValueError(f"The emitted SQL differs beyond the projection for {role}")
        selected[role] = baseline
    return source, selected


def unique_fixture(rows):
    # Preserve PR 13's varied depth, NULL timestamp and late entries. Break finite
    # timestamp ties to compare every returned field, including boundary rows.
    # For at most 100k alerts, 128*i+j is unique and always under 60M microseconds.
    sql = fixture_sql(rows)
    old = "* interval '1 second' END,"
    if sql.count(old) != 1 or rows > 100000:
        raise ValueError("Unknown fixture time expression or size")
    return sql.replace(old, "* interval '1 minute' + (128*i+j)*interval '1 microsecond' END,")


@contextmanager
def cluster(lab, server_options=""):
    bindir = Path(os.environ.get("FASTPATH_PG_BINDIR") or
                  subprocess.check_output(["pg_config", "--bindir"], text=True).strip())
    env = {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "LC_ALL", "LD_LIBRARY_PATH", "TZ") if k in os.environ}
    env.update(PGHOST=str(lab), PGPORT=str(DB_PORT), PYTHONNOUSERSITE="1",
               SECRET_KEY=secrets.token_hex(32), ALERTA_SVR_CONF_FILE=str(lab / "conf.py"))

    def cmd(name, *args, **kwargs):
        binary = bindir / name
        if not binary.is_file() and name in ("psql", "createdb"):
            binary = shutil.which(name) or binary
        return command([str(binary), *map(str, args)], env, lab, **kwargs)

    def sql(statement):
        return cmd("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", "sample", input=statement)

    init = ["--no-locale", "--encoding=UTF8", "--auth-local=peer", "--auth-host=reject", "-D", lab / "pg"]
    if os.environ.get("FASTPATH_PG_SHAREDIR"):
        init.extend(["-L", os.environ["FASTPATH_PG_SHAREDIR"]])
    cmd("initdb", *init)
    cmd("pg_ctl", "-D", lab / "pg", "-l", lab / "pg.log", "-w", "-o",
        f"-h '' -p {DB_PORT} -k {lab} -c max_connections=16 -c shared_buffers=32MB {server_options}", "start")
    try:
        cmd("createdb", "sample")
        env["DATABASE_URL"] = db_url("sample", lab)
        yield env, sql, cmd("postgres", "--version")
    finally:
        cmd("pg_ctl", "-D", lab / "pg", "-m", "fast", "-w", "stop")


def create_keys(lab, env):
    env = dict(env, PYTHONPATH=str(lab / "shipped"))
    keys = {}
    for role in ROLES:
        args = [str(Path(sys.executable).parent / "alertad"), "key", "--force", "--username",
                "bench@example.invalid", "--scope", "read:alerts", "--duration", "10800"]
        if role == "acme":
            args.extend(["--customer", "acme"])
        key = command(args, env, lab)
        if not re.fullmatch(r"[A-Za-z0-9_-]{40}", key) or key in keys.values():
            raise RuntimeError("Could not create distinct disposable read keys")
        keys[role] = key
    return keys


@contextmanager
def api(arm, lab, env, key):
    source = lab / arm
    env = dict(env, PYTHONPATH=str(source), LAB_SOURCE=str(source))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen(16)
        port = sock.getsockname()[1]
        args = [str(Path(sys.executable).parent / "gunicorn"), "--workers", "1", "--threads", "1",
                "--bind", f"fd://{sock.fileno()}", "lab_app:create_app()"]
        with daemon(args, env, lab, lab / f"{arm}.log", (sock.fileno(),)) as proc:
            wait_ready(proc, lambda: transport(port, "", key)("GET", "/alerts/count")[0] == 200)
            yield port


def wire_request(port, path, key=None):
    headers = {"Accept": "application/json", "Accept-Encoding": "identity"}
    if key:
        headers["Authorization"] = "Key " + key
    start = perf_counter_ns()
    connection = HTTPConnection("127.0.0.1", port, timeout=90)
    try:
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        body = response.read(MAX_BODY + 1)
        elapsed = (perf_counter_ns() - start) / 1_000_000
        if len(body) > MAX_BODY or response.getheader("Content-Encoding", "identity") != "identity":
            raise ValueError("Oversized or encoded lab response")
        return response.status, body, elapsed
    finally:
        connection.close()


def validate_body(body, role, expected):
    document = json.loads(body)
    if document["status"] != "ok" or document["total"] != len(expected):
        raise ValueError("Wrong history status or count")
    rows = document["history"]
    actual = [(r["resource"], r["value"], r["id"]) for r in rows]
    if actual != expected:
        raise ValueError("History membership or order differs from the seeded PostgreSQL rows")
    if role == "acme" and any(r["customer"] != "acme" for r in rows):
        raise ValueError("Tenant history contains a foreign row")
    if role == "admin" and all(r["customer"] == "acme" for r in rows):
        raise ValueError("The unrestricted control contains no foreign row")


def timings(ms):
    ranked = sorted(ms)
    def quantile(p):
        return ranked[math.ceil(p * len(ranked)) - 1]
    return {"samples_ms": ms, "median_ms": median(ms), "max_ms": max(ms),
            "p95_ms": quantile(.95) if len(ms) >= 20 else None,
            "p99_ms": quantile(.99) if len(ms) >= 100 else None}


def measure(ports, keys, sql, queries, pairs, *, drops_array=True):
    checks, samples, digests = {}, {}, {}
    for arm in ARMS:
        if wire_request(ports[arm], "/alerts/history?page-size=1")[0] not in (401, 403):
            raise ValueError("Anonymous history request did not receive an authentication denial")
    for role, size in CASES:
        label = f"{role}/{size}"
        page = f"({queries[role]} LIMIT {size} OFFSET 0) p"
        result = sql(f"SELECT json_build_array(resource, value, id) FROM {page} ORDER BY update_time DESC")
        expected = [tuple(json.loads(line)) for line in result.splitlines()]
        if len(expected) != size:
            raise ValueError(f"Insufficient fixture rows for {label}")
        bodies = []
        for arm in ARMS:
            status, body, _ = wire_request(ports[arm], f"/alerts/history?page-size={size}", keys[role])
            if status != 200:
                raise ValueError(f"HTTP {status} for {arm} {label}")
            validate_body(body, role, expected)
            bodies.append(body)
        if bodies[0] != bodies[1]:
            raise ValueError(f"HTTP body differs for {label}")
        digests[label] = sha256(bodies[0]).digest()
        # psycopg2 receives text-format results. A DataRow has a four-byte
        # length for each field, even when the value is null.
        omitted = (int(sql(f"SELECT sum(4 + coalesce(octet_length(history::text), 0)) FROM {page}"))
                   if drops_array else 0)
        checks[label] = {"verified_rows": size, "http_body_bytes": len(bodies[0]),
                         "body_sha256": digests[label].hex(), "pg_datarow_bytes_removed": omitted}
        samples[label] = {arm: [] for arm in ARMS}
    for pair in range(pairs):
        start = pair % len(CASES)
        for role, size in CASES[start:] + CASES[:start]:
            label = f"{role}/{size}"
            arm_order = ARMS if (pair + CASES.index((role, size))) % 2 == 0 else ARMS[::-1]
            for arm in arm_order:
                status, body, elapsed = wire_request(ports[arm], f"/alerts/history?page-size={size}", keys[role])
                if status != 200 or sha256(body).digest() != digests[label]:
                    raise ValueError(f"HTTP response changed during measurement for {arm} {label}")
                samples[label][arm].append(elapsed)
    return {label: {**checks[label], **{arm: timings(ms) for arm, ms in arms.items()}}
            for label, arms in samples.items()}


def run(lab, args):
    candidate = resolve_commit(args.candidate_commit) if args.candidate_commit else None
    source, queries = prepare_sources(lab, args.source_commit, candidate)
    projection = candidate
    if args.format_commit:
        if not candidate:
            raise ValueError("A formatting comparison requires a verified projection commit")
        candidate = resolve_commit(args.format_commit)
        changed = subprocess.check_output(
            ["git", "-C", ROOT, "diff", "--name-only", projection, candidate, "--", "alerta"],
            text=True).splitlines()
        formatter = "alerta/utils/format.py"
        if changed != [formatter]:
            raise ValueError("The formatting candidate must change only the serializer")
        (lab / "projected" / formatter).write_bytes(subprocess.check_output(
            ["git", "-C", ROOT, "show", f"{candidate}:{formatter}"]))
    baseline = source
    drops_array = True
    if args.reference_commit:
        if not candidate:
            raise ValueError("A stock comparison requires an exact Fastpath candidate commit")
        baseline = resolve_commit(args.reference_commit)
        (lab / "shipped").rename(lab / "candidate-base")
        export_application(lab, lab / "shipped", baseline)
        actual = compiled_statements(lab / "shipped")["cases"]
        if all(actual[case]["shipped"] == remove_projection(queries[role]) for role, case in ROLES.items()):
            drops_array = False
        elif any(actual[case]["shipped"] != queries[role] for role, case in ROLES.items()):
            raise ValueError("The reference uses different history selection or tenant predicates")
    (lab / "conf.py").write_text(
        f"BASE_URL = {URL_BASE!r}\nAUTH_REQUIRED = True\nALLOW_READONLY = False\n"
        "SIGNUP_ENABLED = False\nDEBUG = False\nADMIN_USERS = ['bench@example.invalid']\n"
        "FASTPATH_POOL_SIZE = 0\n")
    factories = {arm: "alerta.fastpath" if (lab / arm / "alerta" / "fastpath.py").is_file() else "alerta.app"
                 for arm in ARMS}
    (lab / "lab_app.py").write_text(
        "import os\nfrom pathlib import Path\nimport alerta\n"
        "from importlib import import_module\n"
        "def create_app():\n"
        "    if Path(alerta.__file__).resolve().parent != Path(os.environ['LAB_SOURCE']) / 'alerta':\n"
        "        raise RuntimeError('Wrong API source')\n"
        f"    module = {factories!r}[Path(os.environ['LAB_SOURCE']).name]\n"
        "    return import_module(module).create_app()\n")
    with cluster(lab) as (env, sql, version):
        keys = create_keys(lab, env)
        sql(unique_fixture(args.rows))
        sql("VACUUM ANALYZE alerts")
        with ExitStack() as stack:
            ports = {arm: stack.enter_context(api(arm, lab, env, keys["admin"])) for arm in ARMS}
            results = measure(ports, keys, sql, queries, args.pairs, drops_array=drops_array)
    return {"schema": 1, "source": source, "shipped_http_source": baseline, "projection_commit": projection,
            "candidate_commit": candidate,
            "postgres": version, "python": sys.version.split()[0],
            "rows": args.rows, "pairs": args.pairs, "history_limit": 100, "application_factories": factories,
            "method": "Two exported Flask/Gunicorn backends, one synchronous worker per arm, direct PostgreSQL. "
                      "Same fixed synthetic database and two read keys. Finite history timestamps are unique. "
                      "Full HTTP bodies, scopes and seed order verified before timing. Cases rotate; arms "
                      "alternate first by pair. One sequential client opens a loopback connection per request. "
                      "Timing ends after reading the identity-encoded body, before JSON or digest processing. "
                      "PostgreSQL DataRow savings are calculated from the text values and per-field length, "
                      "excluding metadata and framing. HTTP bytes exclude headers. Tail estimates are nearest "
                      "rank and omitted below 20/100 samples for p95/p99.",
            "emitted_shipped_sql": queries, "results": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable-local", action="store_true", required=True)
    parser.add_argument("--source-commit", default="HEAD")
    parser.add_argument("--candidate-commit", help="Verify the tested application against this exact candidate")
    parser.add_argument("--reference-commit", help="Use this exact reference source for the shipped HTTP arm")
    parser.add_argument("--format-commit", help="Apply the exact single-serializer change on top of the projection")
    parser.add_argument("--rows", type=int, choices=(1000, 100000), default=1000)
    parser.add_argument("--pairs", type=int, choices=(3, 6, 20, 100), default=20)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="fp-history-http-") as directory:
        print(json.dumps(run(Path(directory), args), indent=2))


if __name__ == "__main__":
    main()
