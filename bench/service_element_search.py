"""Compare exact scoped service-label search and a candidate trigram prefilter on a private database."""

import argparse
import ast
from collections import Counter
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import subprocess
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from urllib.parse import urlencode

import psycopg2

# Isolated query-shape subprocesses still need the local benchmark helpers.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from operator_browser import lab_api
from pool_matrix import command, db_url, matrix, transport

CUTOFF = "2030-01-01T00:00:00.000000Z"
EXACT = "EXISTS (SELECT 1 FROM unnest(service) AS member(label) WHERE member.label ILIKE %s ESCAPE '!')"
PREFILTER = "public.trial_service_text(service) ILIKE %s ESCAPE '!'"
ORDER = " ORDER BY last_receive_time DESC, id DESC"
ARMS = ("direct", "ordered", "ordered_gin")
TERMS = {
    "common": "main",
    "rare": "quasar",
    "absent": "skylark",
    "short": "p",
    "two": "ne",
    "punct": "%_!",
    "mixed": "disk%_!queue",
    "unicode": "Étage",
    "greek": "Σ",
    "glued": "frontier",
    "boundary": "fron\x1ftier",
    "changed": "moved-to",
    "east_only": "tenant-east-only",
}
MEASURE = ("common", "rare", "absent", "short", "punct", "mixed", "unicode", "boundary")
ORDER_DDL = "CREATE INDEX trial_service_order ON alerts(customer,last_receive_time DESC,id DESC)"
TRGM_DDL = """
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE FUNCTION public.trial_service_text(pg_catalog.text[]) RETURNS pg_catalog.text
  LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE SET search_path=pg_catalog AS
  'SELECT pg_catalog.array_to_string($1,pg_catalog.chr(31))';
CREATE INDEX trial_service_gin ON alerts USING gin(public.trial_service_text(service) gin_trgm_ops);
"""
# Duplicate labels, edge punctuation and a literal boundary within one member are intentional.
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
MUTATION = """
WITH ids AS (SELECT id,row_number() OVER (ORDER BY last_receive_time,id) AS n FROM alerts
             ORDER BY last_receive_time,id LIMIT 256)
UPDATE alerts a SET service=CASE WHEN ids.n%5=0 THEN NULL WHEN ids.n%7=0 THEN '{}'::text[]
       ELSE ARRAY['moved-to','quasar','moved-to',NULL] END,
       customer=CASE WHEN ids.n%6<>0 THEN a.customer WHEN a.customer='east' THEN 'west' ELSE 'east' END
       FROM ids WHERE a.id=ids.id
"""


def literal(value):
    return "%" + value.replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%"


def eligible(value):
    # Conservative: avoid GIN searches without a plausible unanchored word trigram.
    return re.search(r"[A-Za-z0-9]{3}", value) is not None


def where(term, candidate):
    patterned = literal(term)
    base = "customer=%s AND last_receive_time <= %s::timestamp AND "
    if candidate and eligible(term):
        return base + PREFILTER + " AND " + EXACT, (patterned, patterned)
    return base + EXACT, (patterned,)


def full(cur, term, customer, candidate):
    pred, patterns = where(term, candidate)
    cur.execute("SELECT id,severity,status FROM alerts WHERE " + pred + ORDER, (customer, CUTOFF, *patterns))
    result = sha256()
    severity, status, first = Counter(), Counter(), []
    for ident, sev, state in cur:
        result.update(ident.encode("ascii") + b"\n")
        severity[sev] += 1
        status[state] += 1
        if len(first) < 10:
            first.append(ident)
    return dict(
        count=sum(status.values()),
        digest=result.hexdigest(),
        first=first,
        severity=dict(severity),
        status=dict(status),
    )


def state(cur, candidate):
    return {
        tenant: {case: full(cur, term, tenant, candidate) for case, term in TERMS.items()}
        for tenant in ("west", "east")
    }


def mutation(cur):
    cur.execute("CHECKPOINT")
    cur.execute("SELECT pg_current_wal_insert_lsn()::text")
    start = cur.fetchone()[0]
    before = perf_counter()
    cur.execute(MUTATION)
    if cur.rowcount != 256:
        raise ValueError("Fixture update cardinality changed")
    cur.execute("DELETE FROM alerts WHERE resource='node-257'")
    if cur.rowcount != 1:
        raise ValueError("Missing delete fixture")
    cur.execute("""INSERT INTO alerts(id,resource,event,environment,severity,status,service,customer,last_receive_time)
                   VALUES ('trial-insert','trial-insert','Insert','Production','major','open',
                           ARRAY['inserted','moved-to'],'west','2026-01-01')""")
    ms = (perf_counter() - before) * 1000
    cur.execute("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)::bigint", (start,))
    return dict(updated=256, deleted=1, inserted=1, ms=round(ms, 3), wal_bytes=cur.fetchone()[0])


def query_shapes(source):
    from unittest.mock import patch

    sys.path.insert(0, str(source))
    import alerta
    from alerta.app import db
    from alerta.fastpath import create_app
    from alerta.views.queue import _filtered_query
    from flask import g
    from werkzeug.datastructures import MultiDict

    if Path(alerta.__file__).resolve().parent != source / "alerta":
        raise ValueError("Wrong source for captured SQL")
    app = create_app({"CUSTOMER_VIEWS": True})
    result = {}
    with app.test_request_context("/"):
        g.customers = ["west"]
        for case in MEASURE:
            query = _filtered_query(MultiDict(), {"service-contains": [TERMS[case]]}, CUTOFF)
            result[case] = {}
            with patch.object(db, "_fetchall", return_value=[]) as captured:
                db.get_operator_queue(query, 11)
                captured.assert_called_once()
                result[case]["page"] = captured.call_args.args
                captured.reset_mock()
                db.get_severity_status_counts(query)
                captured.assert_called_once()
                result[case]["count"] = captured.call_args.args
    return result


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


def assert_original(views):
    tree = ast.parse(views)
    binds = [
        stmt.value
        for stmt in tree.body
        if isinstance(stmt, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == "SERVICE_SUBSTRING_SQL" for t in stmt.targets)
    ]
    if len(binds) != 1 or ast.literal_eval(binds[0]) != EXACT.replace("%s", "%(_queue_service_pattern)s"):
        raise ValueError("The reference SQL no longer matches the application")


def candidate_export(source, out):
    # Modify only the ephemeral export served by the candidate's actual HTTP handlers.
    shutil.copytree(source, out, symlinks=True)
    path = out / "alerta/views/queue.py"
    data = path.read_text()
    assert_original(data)
    data = data.replace("import json\n", "import json\nimport re\n", 1)
    needle = "            parts.append(SERVICE_SUBSTRING_SQL)\n"
    replace = (
        "            if re.search(r'[A-Za-z0-9]{3}', values[0]):\n"
        "                parts.append(\"public.trial_service_text(service) ILIKE %(_queue_service_pattern)s ESCAPE '!'\")\n"
        + needle
    )
    if data.count(needle) != 1:
        raise ValueError("Queue predicate changed")
    path.write_text(data.replace(needle, replace))


def reads(source, lab, env, admin, keys, uri, reference, samples):
    measurements = {}
    with lab_api(source, lab, dict(env, GUNICORN_CMD_ARGS="--no-control-socket"), admin, uri) as port:
        for rep in range(samples + 1):
            names = (MEASURE[rep % len(MEASURE) :] + MEASURE[: rep % len(MEASURE)]) if rep else tuple(TERMS)
            for case in names:
                for tenant in ("west", "east") if rep == 0 else ("west",):
                    request = transport(port, "", keys[tenant])
                    expected = reference[tenant][case]
                    for operation in ("page", "count") if rep % 2 == 0 else ("count", "page"):
                        params = {"service-contains": TERMS[case], "as-of": CUTOFF}
                        route = "/alerts/queue"
                        if operation == "page":
                            params["page-size"] = "10"
                        else:
                            route += "/count"
                        start = perf_counter()
                        status, body = request("GET", route + "?" + urlencode(params))
                        ms = (perf_counter() - start) * 1000
                        if status != 200 or body.get("status") != "ok":
                            raise ValueError(f"{tenant} {case} {operation}: HTTP {status}")
                        if operation == "page":
                            rows = body["alerts"]
                            if (
                                [x["id"] for x in rows] != expected["first"]
                                or any(x["customer"] != tenant for x in rows)
                                or body["more"] != (expected["count"] > 10)
                            ):
                                raise ValueError(f"{tenant} {case}: HTTP IDs/visibility/lookahead")
                        elif (body["total"], body["severityCounts"], body["statusCounts"]) != (
                            expected["count"],
                            expected["severity"],
                            expected["status"],
                        ):
                            raise ValueError(f"{tenant} {case}: HTTP distribution")
                        if rep and tenant == "west":
                            measurements.setdefault(case, {}).setdefault(operation, []).append(round(ms, 3))
    for case, ops in measurements.items():
        for op, values in ops.items():
            ops[op] = {"ms": values, "median_ms": round(median(values), 3)}
    return measurements


def collation_probe(cur):
    """Record installation-dependent observations on edge labels. C/UTF8 alone is timed."""
    cur.execute("""SELECT collname FROM pg_collation WHERE collname IN ('C','C.utf8','C.UTF-8','und-x-icu','tr-x-icu')
                   AND collisdeterministic ORDER BY collname""")
    collations = [row[0] for row in cur]
    output = {}
    for collation in collations:
        # Names are selected from a closed list; use quoted identifiers even here.
        from psycopg2.sql import Identifier, SQL

        coll = Identifier(collation)
        exact = SQL("EXISTS (SELECT FROM unnest(labels) l WHERE l COLLATE {c} ILIKE %s ESCAPE '!')").format(
            c=coll
        )
        joined = SQL("public.trial_service_text(labels) COLLATE {c} ILIKE %s ESCAPE '!'").format(c=coll)
        fixture = SQL("""WITH fixture(labels) AS (VALUES (NULL::text[]),(ARRAY[]::text[]),
                 (ARRAY[NULL]::text[]),(ARRAY['fron','tier']),(ARRAY['fron'||chr(31)||'tier']),
                 (ARRAY['BAK','İstanbul','I','ı','i','AΣ','ΣΑ','Étage','étage',chr(37)||'_!','foo','foo'])) """)
        query = fixture + SQL("""SELECT count(*) FILTER (WHERE ({exact}) AND ({joined}) IS NOT TRUE),
                 count(*) FILTER (WHERE ({joined}) AND NOT ({exact})) FROM fixture""").format(
            exact=exact, joined=joined
        )
        false_neg = false_pos = 0
        for term in (*TERMS.values(), "istan", "ıst", "i", "ς", "σ", "σΑ", "étage", "étage"):
            v = literal(term)
            cur.execute(query, (v, v, v, v))
            n, p = cur.fetchone()
            false_neg += n
            false_pos += p
        output[collation] = {"false_negatives": false_neg, "concat_only_false_positives": false_pos}
    return output


def run(args):
    def experiment(lab, env, admin, cmd, sql, _baseline, source):
        export = lab / "candidate"
        cand = lab / "candidate-gin"
        candidate_export(export, cand)
        keys = {}
        for tenant in ("east", "west"):
            keys[tenant] = command(
                [
                    str(Path(sys.executable).parent / "alertad"),
                    "key",
                    "--force",
                    "--username",
                    "bench@example.invalid",
                    "--scope",
                    "read:alerts",
                    "--customer",
                    tenant,
                    "--duration",
                    "3600",
                ],
                dict(env, DATABASE_URL=db_url("seed", lab), PYTHONPATH=str(export)),
                lab,
            )
        with (lab / "conf.py").open("a") as f:
            f.write("\nCUSTOMER_VIEWS = True\n")
        sql("seed", SEED)
        sql("seed", "VACUUM ANALYZE alerts")
        results = {
            "rows": args.rows,
            "source": source,
            "postgres": cmd("postgres", "--version"),
            "samples": args.samples,
            "order": args.order,
            "http_pool_size": 4,
            "arms": {},
        }
        refs = {}
        arms = {
            "forward": ARMS,
            "reverse": tuple(reversed(ARMS)),
            "ordered-first": ("ordered", "direct", "ordered_gin"),
        }[args.order]
        for arm in arms:
            cmd("createdb", "-T", "seed", "trial")
            uri = db_url("trial", lab)
            try:
                if arm != "direct":
                    sql("trial", ORDER_DDL)
                if arm == "ordered_gin":
                    sql("trial", TRGM_DDL)
                sql("trial", "ANALYZE alerts")
                with closing(psycopg2.connect(uri, user=env["PGUSER"], password=env["PGPASSWORD"])) as conn:
                    conn.autocommit = True
                    with conn.cursor() as cur:
                        cur.execute(
                            "SELECT datcollate,datctype,pg_encoding_to_char(encoding) FROM pg_database WHERE datname=current_database()"
                        )
                        locale = cur.fetchone()
                        if tuple(locale) != ("C", "C", "UTF8"):
                            raise ValueError(f"Unexpected benchmark locale {locale}")
                        do_gin = arm == "ordered_gin"
                        direct = state(cur, False)
                        if refs.setdefault("before", direct) != direct or (
                            do_gin and state(cur, True) != direct
                        ):
                            raise ValueError("Full ID/distribution mismatch before writes")
                        before = direct
                        if before["west"]["east_only"]["count"] or not before["east"]["east_only"]["count"]:
                            raise ValueError("Tenant isolation fixture")
                        if any(
                            before[t]["glued"]["count"] or not before[t]["boundary"]["count"]
                            for t in ("west", "east")
                        ):
                            raise ValueError("Boundary fixture")
                        measured = reads(
                            cand if do_gin else export, lab, env, admin, keys, uri, before, args.samples
                        )
                        source_dir = cand if do_gin else export
                        shapes = json.loads(
                            subprocess.check_output(
                                [
                                    sys.executable,
                                    "-I",
                                    "-B",
                                    str(Path(__file__).resolve()),
                                    "--query-shapes",
                                    str(source_dir),
                                ],
                                cwd=lab,
                                env=dict(env, DATABASE_URL=uri),
                                text=True,
                                timeout=30,
                            )
                        )
                        arm_result = dict(
                            http=measured,
                            plans={
                                case: {op: plan(cur, *shapes[case][op]) for op in ("page", "count")}
                                for case in MEASURE
                            },
                        )
                        if do_gin:
                            profiles = collation_probe(cur)
                            if (
                                profiles["C"]["false_negatives"]
                                or not profiles["C"]["concat_only_false_positives"]
                            ):
                                raise ValueError("C collation counterexample gate")
                            arm_result["explicit_collations"] = profiles
                        cur.execute(
                            "SELECT relname,pg_relation_size(oid) FROM pg_class WHERE relname IN ('trial_service_gin','trial_service_order') ORDER BY relname"
                        )
                        arm_result["added_index_bytes"] = dict(cur.fetchall())
                        arm_result["writes"] = mutation(cur)
                        if do_gin:
                            cur.execute("SELECT pg_current_wal_insert_lsn()::text")
                            cleanup_start = cur.fetchone()[0]
                            start = perf_counter()
                            cur.execute("SELECT gin_clean_pending_list('trial_service_gin'::regclass)")
                            pages = cur.fetchone()[0]
                            ms = (perf_counter() - start) * 1000
                            cur.execute(
                                "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)::bigint",
                                (cleanup_start,),
                            )
                            arm_result["pending_gin_cleanup"] = dict(
                                pages=pages, ms=round(ms, 3), wal_bytes=cur.fetchone()[0]
                            )
                        after = state(cur, False)
                        if refs.setdefault("after", after) != after or (do_gin and state(cur, True) != after):
                            raise ValueError("Full ID/distribution mismatch after writes")
                        if any(
                            after[t]["changed"]["count"] <= before[t]["changed"]["count"]
                            for t in ("west", "east")
                        ):
                            raise ValueError("Missing new service visibility")
                        reads(source_dir, lab, env, admin, keys, uri, after, 0)
                        arm_result["post_write_http_verified"] = True
                        results["arms"][arm] = arm_result
                        results["locale"] = locale
            finally:
                cmd("dropdb", "trial")
        results["truth"] = {
            when: {
                t: {key: dict(count=x["count"], ids_sha256=x["digest"]) for key, x in vals.items()}
                for t, vals in bytenant.items()
            }
            for when, bytenant in refs.items()
        }
        return results

    with TemporaryDirectory(prefix="fp-svc-") as lab:
        return matrix(Path(lab), args, experiment=experiment)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--query-shapes":
        print(json.dumps(query_shapes(Path(sys.argv[2]).resolve())))
        sys.exit()
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--disposable-local", required=True, action="store_true")
    p.add_argument("--rows", type=int, choices=(1000, 100000), default=1000)
    p.add_argument("--samples", type=int, choices=(3, 5, 9), default=3)
    p.add_argument("--order", choices=("forward", "reverse", "ordered-first"), default="forward")
    print(json.dumps(run(p.parse_args()), indent=2))
