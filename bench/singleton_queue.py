"""Qualify a singleton visibility equality with and without the optional tenant-ordering index."""

import argparse
from collections import Counter
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
from inspect import signature
import json
from pathlib import Path
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter, time
from urllib.parse import urlencode
from unittest.mock import patch

import jwt
import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
from operator_browser import lab_api
from pool_matrix import command, db_url, matrix
CUTOFF = "2030-01-01T00:00:00.000000Z"

ORDER = " ORDER BY last_receive_time DESC, id DESC"

ORDER_DDL = "CREATE INDEX trial_service_order ON alerts(customer,last_receive_time DESC,id DESC)"

SEED = """
WITH src AS (SELECT id,substring(resource from 6)::integer AS n FROM alerts)
UPDATE alerts a SET customer=CASE WHEN n%2=0 THEN 'west' ELSE 'east' END,
  service=CASE
    WHEN n%997 IN (0,1) THEN ARRAY['QUASAR','quasar',NULL]
    WHEN n%503 IN (0,1) THEN ARRAY['disk%_!Queue','Étage','AΣ','İstanbul',NULL]
    WHEN n%239 IN (0,1) THEN ARRAY['fron','tier','fron','Σ']
    WHEN n%317 IN (0,1) THEN ARRAY['fron'||chr(31)||'tier']
    WHEN n%103 IN (0,1) THEN NULL
    WHEN n%101 IN (0,1) THEN '{}'::text[]
    WHEN n%113 IN (0,1) THEN ARRAY[NULL]::text[]
    WHEN n%23=3 AND n%2=1 THEN ARRAY['tenant-east-only']
    WHEN n%5<3 THEN ARRAY['Main Console','support','main console']
    ELSE ARRAY['Backend','metrics'] END
  FROM src WHERE a.id=src.id
"""

def plan(cur, sql, bindings):
    cur.execute("EXPLAIN (ANALYZE,BUFFERS,TIMING OFF,FORMAT JSON) " + sql, bindings)
    top = cur.fetchone()[0][0]

    def indexes(node):
        return ([node["Index Name"]] if "Index Name" in node else []) + [
            idx for child in node.get("Plans", []) for idx in indexes(child)
        ]

    return dict(
        indexes=indexes(top["Plan"]),
        shared_blocks=top["Plan"]["Shared Hit Blocks"] + top["Plan"]["Shared Read Blocks"],
        execution_ms=top["Execution Time"],
    )

REFERENCE = "cafd121af2efcdfc68fc6009f4b3c7ca474d7fe3"
SCOPES = {
    "west": ["west"],
    "east": ["east"],
    "both": ["west", "east"],
    "admin": [],
    "empty": ["no-such-tenant"],
}
CASES = {
    "plain": {},
    "common": {"service-contains": "main"},
    "rare": {"service-contains": "quasar"},
    "absent": {"service-contains": "skylark"},
    "short": {"service-contains": "p"},
    "combined": {"service-contains": "main", "q": "resource:node", "severity": "normal", "status": "open"},
}
ARMS = (("shipped", False), ("candidate", False), ("shipped", True), ("candidate", True))
AUDIENCE = "singleton-queue.invalid"


def capture(source):
    sys.path.insert(0, str(source))
    import alerta
    from alerta.app import db
    from alerta.fastpath import create_app
    from alerta.views.queue import _filtered_query, _filters
    from flask import g
    from werkzeug.datastructures import MultiDict

    if Path(alerta.__file__).resolve().parent != source / "alerta":
        raise ValueError("Wrong statement capture checkout")
    app = create_app()
    statements = {}
    with app.test_request_context("/"):
        for principal, scope in SCOPES.items():
            g.customers = scope
            statements[principal] = {}
            for case, filters in CASES.items():
                search, pickers = _filters(MultiDict(filters), set())
                plain = _filtered_query(search, pickers, CUTOFF)
                page_query = (
                    _filtered_query(search, pickers, CUTOFF, ordered_page=True)
                    if "ordered_page" in signature(_filtered_query).parameters
                    else plain
                )
                item = dict(where=page_query.where, vars=page_query.vars)
                with patch.object(db, "_fetchall", return_value=[]) as fetched:
                    db.get_operator_queue(page_query, 11)
                    fetched.assert_called_once()
                    item["page"] = fetched.call_args.args
                    fetched.reset_mock()
                    db.get_severity_status_counts(plain)
                    fetched.assert_called_once()
                    item["count"] = fetched.call_args.args
                statements[principal][case] = item
    return statements


def check_shape(statement, principal, candidate):
    where = statement["where"]
    scope = SCOPES[principal]
    if ("customer=ANY(%(customers)s)" in where) != bool(scope):
        raise ValueError("Original visibility clause changed")
    if scope and statement["vars"]["customers"] != scope:
        raise ValueError("Scope bind changed")
    expected = candidate and len(scope) == 1
    if ("customer=%(_queue_single_customer)s" in where) != expected:
        raise ValueError("Scalar equality eligibility mismatch")
    if expected and statement["vars"]["_queue_single_customer"] != scope[0]:
        raise ValueError("Scalar visibility bind changed")


def truth(cur, item):
    cur.execute("SELECT id,customer,severity,status FROM alerts WHERE " + item["where"] + ORDER, item["vars"])
    digest = sha256()
    first = []
    counts, sev, status = Counter(), Counter(), Counter()
    for ident, customer, severity, state in cur:
        digest.update(ident.encode("ascii") + b"\n")
        counts[customer or "(unset)"] += 1
        sev[severity] += 1
        status[state] += 1
        if len(first) < 20:
            first.append(ident)
    return dict(
        count=sum(counts.values()),
        ids_sha256=digest.hexdigest(),
        first=first,
        customers=dict(counts),
        severity=dict(sev),
        status=dict(status),
    )


def scope_check(truths):
    for case in CASES:
        west, east, both, admin, empty = (truths[p][case] for p in SCOPES)
        if (
            set(west["customers"]) - {"west"}
            or set(east["customers"]) - {"east"}
            or empty["count"]
            or both["count"] != west["count"] + east["count"]
            or set(both["customers"]) - {"west", "east"}
            or admin["count"] != both["count"] + admin["customers"].get("(unset)", 0)
        ):
            raise ValueError("Customer visibility mismatch")
    if not truths["admin"]["plain"]["customers"].get("(unset)"):
        raise ValueError("No unowned row distinguishes global and two-tenant views")


def credentials(env, admin, west_key):
    now = int(time())
    keys = {"admin": "Key " + admin, "west": "Key " + west_key}
    for name in ("east", "both", "empty"):
        claims = {
            "sub": "trial-" + name,
            "typ": "Bearer",
            "iss": "https://singleton-queue.invalid",
            "preferred_username": name + "@example.invalid",
            "aud": AUDIENCE,
            "iat": now,
            "nbf": now - 1,
            "exp": now + 1800,
            "customers": SCOPES[name],
            "scope": "read:alerts",
        }
        keys[name] = "Bearer " + jwt.encode(claims, env["SECRET_KEY"], algorithm="HS256")
    return keys


def fetch(port, header, operation, params):
    with closing(HTTPConnection("127.0.0.1", port, timeout=10)) as conn:
        route = "/alerts/queue" + ("/count" if operation == "count" else "")
        conn.request("GET", route + "?" + urlencode(params), headers={"Authorization": header})
        reply = conn.getresponse()
        raw = reply.read(1048577)
        if len(raw) > 1048576:
            raise ValueError("Unbounded HTTP response")
        return reply.status, json.loads(raw)


def request_case(port, header, case, op, reference, offset=0, cursor=None):
    params = dict(CASES[case], **{"as-of": CUTOFF})
    if op == "page":
        params["page-size"] = "10"
        if cursor:
            params["cursor"] = cursor
    start = perf_counter()
    code, data = fetch(port, header, op, params)
    ms = (perf_counter() - start) * 1000
    if code != 200 or data.get("status") != "ok":
        raise ValueError(f"{case}/{op} unexpected HTTP {code}")
    if op == "count":
        if (data["total"], data["severityCounts"], data["statusCounts"]) != (
            reference["count"],
            reference["severity"],
            reference["status"],
        ):
            raise ValueError("HTTP count distribution changed")
    elif [row["id"] for row in data["alerts"]] != reference["first"][offset : offset + 10] or data[
        "more"
    ] != (reference["count"] > offset + 10):
        raise ValueError("HTTP ordered IDs or cursor lookahead changed")
    return round(ms, 3), data.get("nextCursor")


def http_reads(export, lab, env, admin, auth, uri, truths, samples):
    times = {}
    with lab_api(export, lab, dict(env, GUNICORN_CMD_ARGS="--no-control-socket"), admin, uri) as port:
        for principal, header in auth.items():
            for case in CASES:
                want = truths[principal][case]
                _, cursor = request_case(port, header, case, "page", want)
                request_case(port, header, case, "count", want)
                if cursor:
                    request_case(port, header, case, "page", want, 10, cursor)
                if principal == "west" and case == "plain":
                    code, _ = fetch(
                        port, auth["east"], "page", {"page-size": "10", "cursor": cursor, "as-of": CUTOFF}
                    )
                    if code != 400:
                        raise ValueError("Cross-principal cursor accepted")
        for rep in range(samples):
            names = list(CASES)
            names = names[rep % len(names) :] + names[: rep % len(names)]
            for case in names:
                for principal in ("west", "both", "admin") if case == "common" else ("west",):
                    for op in ("page", "count") if rep % 2 == 0 else ("count", "page"):
                        ms, _ = request_case(port, auth[principal], case, op, truths[principal][case])
                        times.setdefault(principal + "/" + case, {}).setdefault(op, []).append(ms)
    return {
        k: {op: {"ms": v, "median_ms": round(median(v), 3)} for op, v in ops.items()}
        for k, ops in times.items()
    }


def run(args):
    def experiment(lab, env, admin, cmd, sql, _base, source):
        copies = {"shipped": lab / "baseline", "candidate": lab / "candidate"}
        with (lab / "conf.py").open("a") as file:
            file.write(f"\nCUSTOMER_VIEWS = True\nOAUTH2_CLIENT_ID = {AUDIENCE!r}\n")
        key = command(
            [
                str(Path(sys.executable).parent / "alertad"),
                "key",
                "--force",
                "--username",
                "bench@example.invalid",
                "--scope",
                "read:alerts",
                "--customer",
                "west",
                "--duration",
                "3600",
            ],
            dict(env, DATABASE_URL=db_url("seed", lab), PYTHONPATH=str(copies["candidate"])),
            lab,
        )
        auth = credentials(env, admin, key)
        sql("seed", SEED)
        sql(
            "seed",
            """UPDATE alerts SET
            customer=CASE WHEN substring(resource FROM 6)::int%613=0 THEN NULL ELSE customer END,
            last_receive_time=CASE WHEN substring(resource FROM 6)::int%103=0 THEN timestamp '2031-01-01'
                                   ELSE date_trunc('minute',last_receive_time) END""",
        )
        sql("seed", "VACUUM ANALYZE alerts")
        result = dict(
            source=source,
            reference=REFERENCE,
            rows=args.rows,
            samples=args.samples,
            order=args.order,
            postgres=cmd("postgres", "--version"),
            arms={},
        )
        # Establish stock truth independently, even when the candidate is timed first.
        shapes = {}
        oracle = None
        for version, export in copies.items():
            shapes[version] = json.loads(
                subprocess.check_output(
                    [
                        sys.executable,
                        "-I",
                        "-B",
                        str(Path(__file__).resolve()),
                        "--query-shapes",
                        str(export),
                    ],
                    env=dict(env, DATABASE_URL=db_url("seed", lab)),
                    text=True,
                    cwd=lab,
                    timeout=60,
                )
            )
            with (
                closing(
                    psycopg2.connect(db_url("seed", lab), user=env["PGUSER"], password=env["PGPASSWORD"])
                ) as conn,
                conn.cursor() as cur,
            ):
                observed = {}
                for name, cases in shapes[version].items():
                    observed[name] = {}
                    for case, stmt in cases.items():
                        check_shape(stmt, name, version == "candidate" and case == "plain")
                        observed[name][case] = truth(cur, stmt)
                scope_check(observed)
                if version == "shipped":
                    oracle = observed
                elif observed != oracle:
                    raise ValueError("Full ID digest, page ordering or counts changed")
        for name, scope in SCOPES.items():
            for case in CASES:
                reference, candidate = (shapes[version][name][case] for version in ("shipped", "candidate"))
                if reference["count"] != candidate["count"]:
                    raise ValueError("Count SQL/bindings changed")
                if (len(scope) != 1 or case != "plain") and reference["page"] != candidate["page"]:
                    raise ValueError("Fallback page SQL/bindings changed")
        result["queries_verified"] = {
            "identical_count_sql_and_bindings": len(SCOPES) * len(CASES),
            "identical_page_sql_and_bindings": sum(
                len(scope) != 1 or case != "plain" for scope in SCOPES.values() for case in CASES
            ),
            "scalar_plain_page_scopes": [name for name, scope in SCOPES.items() if len(scope) == 1],
        }
        result["truth"] = {
            p: {
                c: {k: v for k, v in t.items() if k in ("count", "ids_sha256", "customers")}
                for c, t in cases.items()
            }
            for p, cases in oracle.items()
        }
        for version, indexed in ARMS if args.order == "forward" else tuple(reversed(ARMS)):
            label = version + ("_ordered" if indexed else "_stock_indexes")
            cmd("createdb", "-T", "seed", "trial")
            try:
                if indexed:
                    sql("trial", ORDER_DDL)
                sql("trial", "ANALYZE alerts")
                uri = db_url("trial", lab)
                measurements = http_reads(copies[version], lab, env, admin, auth, uri, oracle, args.samples)
                with (
                    closing(psycopg2.connect(uri, user=env["PGUSER"], password=env["PGPASSWORD"])) as conn,
                    conn.cursor() as cur,
                ):
                    plans = {
                        case: {op: plan(cur, *shapes[version]["west"][case][op]) for op in ("page", "count")}
                        for case in CASES
                    }
                    cur.execute("SELECT to_regclass('trial_service_gin') IS NULL")
                    if not cur.fetchone()[0]:
                        raise ValueError("Unexpected GIN index")
                    result["arms"][label] = {"http": measurements, "single_tenant_plans": plans}
            finally:
                cmd("dropdb", "trial")
        return result

    with TemporaryDirectory(prefix="fp-sq-") as tmp:
        return matrix(Path(tmp), args, experiment=experiment, baseline=REFERENCE)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--query-shapes":
        print(json.dumps(capture(Path(sys.argv[2]).resolve())))
        sys.exit()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable-local", action="store_true", required=True)
    parser.add_argument("--rows", type=int, choices=(1000, 100000), default=100000)
    parser.add_argument("--samples", type=int, choices=(3, 5, 9), default=5)
    parser.add_argument("--order", choices=("forward", "reverse"), default="forward")
    print(json.dumps(run(parser.parse_args()), indent=2))
