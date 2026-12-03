"""Compare stock Alerta 9.1.0 reads over direct and transaction-pooled connections."""

from contextlib import closing, contextmanager, nullcontext
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import sys
from urllib.parse import urlencode

import psycopg2

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "urgency_sort"))
import upstream
from upstream import trial

sys.path.insert(0, str(HERE))
import prepared

ROUTES = ("page", "count")
CASES = (("east", "open"), ("admin", "open"), ("none", "open"), ("east", "closed"))
WHEN = "2030-01-01T00:00:00.000Z"
POOL_PORT = 17433
DB = "plan_lab"
INDEX = "lab_open_customer"


def canonical(obj):
    return sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def truth(uri, role, status, route):
    # The standalone stock count has no implicit as-of ceiling. The list has one.
    scope = trial.SCOPES[role]
    clause = "status=%(status)s"
    args = {"status": status, "tenant": scope, "labels": list(trial.CUSTOM), "codes": list(trial.CUSTOM.values())}
    if scope:
        clause += " AND customer=ANY(%(tenant)s)"
    if route == "page":
        clause += " AND last_receive_time <= timestamp '2030-01-01'"
    grouped = trial.query(uri, "SELECT severity,status,count(*) FROM alerts WHERE " + clause + " GROUP BY 1,2", args)
    counts = {sev: n for sev, _, n in grouped}
    result = {"total": sum(counts.values()), "severityCounts": counts, "statusCounts": {status: sum(counts.values())} if counts else {}}
    if route == "page":
        # Deterministic high-severity fixture rows have unique times within the requested first ten ranks.
        ids = trial.query(uri, """SELECT id,l.code,last_receive_time FROM alerts
            JOIN unnest(%(labels)s::text[],%(codes)s::bigint[]) l(label,code) ON severity=l.label
            WHERE """ + clause + " ORDER BY l.code,last_receive_time DESC,id LIMIT 11", args)
        trial.check(len({(r[1], r[2]) for r in ids}) == len(ids), "Selected fixture has ambiguous public sort positions")
        result["ids"] = [r[0] for r in ids[:10]]
    return result


def request(port, token, role, status, route, expected):
    params = [("status", status)]
    if route == "page":
        params.extend([*trial.SORT, ("page-size", 10), ("page", 1), ("to-date", WHEN)])
    path = ("/alerts" if route == "page" else "/alerts/count") + "?" + urlencode(params)
    code, body, ms = upstream.get(port, token, path)
    trial.check(code == 200 and body["status"] == "ok", "Stock request failed: " + repr((role, status, route, code)))
    trial.check(all(body[k] == expected[k] for k in ("total", "severityCounts", "statusCounts")), "Wrong counts")
    if route == "page":
        trial.check([a["id"] for a in body["alerts"]] == expected["ids"], "Wrong scoped ordered IDs")
        trial.check(all(a["status"] == status and (not trial.SCOPES[role] or a["customer"] in trial.SCOPES[role]) for a in body["alerts"]), "Visibility changed")
        if not body["alerts"]:
            trial.check(body["message"] == "not found" and body["lastTime"], "Wrong empty response")
            body["lastTime"] = "<request-clock>"
    return canonical(body), ms


def pool_state(rig):
    uri = trial.db_url("pgbouncer", rig, POOL_PORT)
    with closing(psycopg2.connect(uri)) as con:
        con.autocommit = True
        with con.cursor() as q:
            q.execute("SHOW CONFIG")
            config = {k: v for k, v, *_ in q.fetchall()}
            q.execute("SHOW STATS")
            mapped = [dict(zip([c.name for c in q.description], row)) for row in q.fetchall()]
    actual = next((r for r in mapped if r["database"] == DB), {})
    return {
        "mode": config["pool_mode"], "max_prepared": int(config["max_prepared_statements"]),
        "pool_size": int(config["default_pool_size"]),
        "total_xacts": int(actual.get("total_xact_count", 0)), "total_queries": int(actual.get("total_query_count", 0)),
    }


@contextmanager
def pool(rig, env, uri):
    binary = shutil.which("pgbouncer")
    if not binary:
        raise ValueError("A local PgBouncer with protocol-level prepared statements is required")
    user = trial.one(uri, "SELECT current_user")
    trial.check(re.fullmatch(r"[a-zA-Z0-9_-]+", user), "Unexpected generated local role")
    # Both servers listen only on sockets in the same mode-0700 mktemp directory.
    (rig / "pool-users").write_text(f'"{user}" ""\n')
    (rig / "pool-users").chmod(0o600)
    conf = rig / "pool.ini"
    conf.write_text(f"""[databases]
{DB} = host={rig} port=17432 dbname={DB}
[pgbouncer]
listen_addr =
listen_port = {POOL_PORT}
unix_socket_dir = {rig}
unix_socket_mode = 0700
auth_type = trust
auth_file = {rig}/pool-users
admin_users = {user}
pool_mode = transaction
default_pool_size = 2
max_db_connections = 2
max_prepared_statements = 100
""")
    with trial.daemon([binary, str(conf)], env, rig, rig / "pool.log") as proc:
        trial.wait_ready(proc, lambda: (rig / f".s.PGSQL.{POOL_PORT}").is_socket())
        bouncer = trial.db_url(DB, rig, POOL_PORT)
        trial.check(trial.one(bouncer, "SELECT current_database()") == DB, "PgBouncer routed to a different database")
        state = pool_state(rig)
        trial.check((state["mode"], state["pool_size"], state["max_prepared"]) == ("transaction", 2, 100), "Different pool")
        yield bouncer


def enable_plans(catalog, enabled):
    for key, val in (("session_preload_libraries", "'auto_explain'"), ("auto_explain.log_min_duration", "0"),
                     ("auto_explain.log_analyze", "on"), ("auto_explain.log_buffers", "on"),
                     ("auto_explain.log_timing", "off"), ("auto_explain.log_format", "'json'")):
        trial.query(catalog, f"ALTER DATABASE {DB} SET {key} = {val}" if enabled else f"ALTER DATABASE {DB} RESET {key}")


def logged_sql(raw):
    # All forwarded bodies are synthetic. Only the public alert table's three query shapes are exported.
    plans = {}
    for m in re.finditer(r"\bplan:\s*", raw):
        text = raw[m.end():].lstrip()
        if not text.startswith(("{", "[")):
            continue
        doc, _ = json.JSONDecoder().raw_decode(text)
        if isinstance(doc, list):
            doc = doc[0]
        sql = " ".join(doc.get("Query Text", "").strip().split())
        if not re.search(r"\bFROM alerts\b", sql, re.I) or not sql.upper().startswith("SELECT"):
            continue
        if re.search(r"ORDER BY s\.code", sql, re.I):
            kind = "page"
        elif re.match(r"SELECT severity,\s*COUNT\(", sql, re.I):
            kind = "severity"
        elif re.match(r"SELECT status,\s*COUNT\(", sql, re.I):
            kind = "status"
        else:
            continue
        if kind in plans:
            raise ValueError("Multiple target statements for one HTTP call")
        plans[kind] = {"sql": sql, "plan": prepared.plan_summary(doc["Plan"])}
    return plans


def inspect_http(rig, env, app_uri, tokens, truths):
    log = rig / "pg.log"
    observed = {}
    with upstream.app(rig, env, app_uri) as port:
        for role, status in CASES:
            for route in ROUTES:
                start = log.stat().st_size
                request(port, tokens[role], role, status, route, truths[(role, status, route)])
                with log.open("rb") as f:
                    f.seek(start)
                    rows = logged_sql(f.read().decode())
                trial.check(set(rows) == ({"page","status","severity"} if route == "page" else {"status","severity"}), "Missing real PostgreSQL plans: " + repr(rows.keys()))
                for data in rows.values():
                    sql = data["sql"]
                    trial.check(re.search(r'"status"\s*=\s*\'' + status + "'", sql) and "$1" not in sql, "Stock wire status did not appear as a known literal")
                observed["/".join((role, status, route))] = rows
    return observed


def http_samples(rig, env, app_uri, tokens, truths):
    keys = [(role, status, route) for role, status in CASES for route in ROUTES]
    cells = {"/".join(k): {"ms": [], "body_sha256": None} for k in keys}
    with upstream.app(rig, env, app_uri) as port:
        trial.check(upstream.get(port, "", "/alerts?status=open")[0] == 401, "List allowed anonymous access")
        trial.check(upstream.get(port, "", "/alerts/count?status=open")[0] == 401, "Count allowed anonymous access")
        for i in range(12):
            for key in keys if i % 2 == 0 else reversed(keys):
                role, status, route = key
                digest, ms = request(port, tokens[role], *key, truths[key])
                r = cells["/".join(key)]
                trial.check(r["body_sha256"] in (None, digest), "Repeated response changed")
                r["body_sha256"] = digest
                if i >= 2:
                    r["ms"].append(ms)
    return cells


def main(rig, partial):
    release = upstream.verify_binary(rig)
    env = dict(os.environ, SECRET_KEY=secrets.token_hex(32))
    tokens = {role: trial.bearer(env["SECRET_KEY"], role) for role, _ in CASES}
    catalog = trial.db_url("postgres", rig)
    out = []
    def checkpoint():
        tmp = partial.with_suffix(".temporary")
        tmp.write_text(json.dumps({"status": "PARTIAL", "populations": out}, separators=(",", ":")))
        tmp.replace(partial)

    with trial.cluster(rig, env) as pg_version:
        trial.seed(rig, env, upstream=True)
        for name, condition in (("sparse", "i%997=0"), ("quarter", "i%401<100")):
            base_name = "base_" + name
            trial.query(catalog, f"CREATE DATABASE {base_name} TEMPLATE seed STRATEGY FILE_COPY")
            base = trial.db_url(base_name, rig)
            trial.query(base, "UPDATE alerts SET status=CASE WHEN " +
                        condition.replace("i%", "substring(resource FROM 'host-(.*)')::int%") +
                        " THEN 'open' ELSE 'closed' END WHERE resource LIKE 'host-%'")
            trial.query(base, "VACUUM ANALYZE alerts")
            truths = {(role, status, route): truth(base, role, status, route) for role, status in CASES for route in ROUTES}
            dist = trial.query(base, "SELECT customer,status,count(*) FROM alerts GROUP BY 1,2 ORDER BY 1 NULLS LAST,2")
            pop = {"population": name, "distribution": dist, "oracles": {"/".join(k): v for k, v in truths.items()}, "visits": [], "diagnostics": {}}
            out.append(pop)
            reference = None
            for i, indexed in enumerate((False, True, True, False)):
                trial.query(catalog, f"CREATE DATABASE {DB} TEMPLATE {base_name} STRATEGY FILE_COPY")
                uri = trial.db_url(DB, rig)
                ix = trial.layout(rig, uri, ("open_customer",) if indexed else ())
                # Representative recent updates in every clone before any HTTP work.
                n = trial.one(uri, """WITH u AS (UPDATE alerts SET duplicate_count=duplicate_count+1
                    WHERE substring(resource FROM 'host-(.*)')::int%13=0 RETURNING 1) SELECT count(*) FROM u""")
                trial.query(uri, "ANALYZE alerts")
                cells = {}
                visit = {"visit": i + 1, "indexed": indexed, "dirty_updates": n, "index": ix, "transport": cells}
                pop["visits"].append(visit)
                for route in (("direct", "transaction") if i % 2 == 0 else ("transaction", "direct")):
                    with (pool(rig, env, uri) if route == "transaction" else nullcontext(uri)) as app_uri:
                        before = pool_state(rig) if route == "transaction" else None
                        result = http_samples(rig, env, app_uri, tokens, truths)
                        after = pool_state(rig) if route == "transaction" else None
                        if before:
                            trial.check(after["total_xacts"] > before["total_xacts"], "PgBouncer observed no HTTP client transactions")
                        digests = {k: v["body_sha256"] for k, v in result.items()}
                        trial.check(reference in (None, digests), "HTTP result changed with layout, pooling or visit order")
                        reference = digests
                        cells[route] = {"reads": result, "pool_before": before, "pool_after": after}
                        checkpoint()
                if i in (0, 1):
                    # Fresh worker+database sessions with tracking enabled only outside timed HTTP runs.
                    enable_plans(catalog, True)
                    for route in ("direct", "transaction"):
                        with (pool(rig, env, uri) if route == "transaction" else nullcontext(uri)) as app_uri:
                            cells[route]["actual_http_plans"] = inspect_http(rig, env, app_uri, tokens, truths)
                            checkpoint()
                    enable_plans(catalog, False)
                if i == 1:
                    matched = cells["direct"]["actual_http_plans"]
                    pop["diagnostics"] = prepared.run(rig, env, uri, lambda: pool(rig, env, uri), matched, truths)
                    checkpoint()
                print("Verified", name, "visit", i+1, "indexed", indexed, file=sys.stderr, flush=True)
                trial.query(catalog, f"DROP DATABASE {DB}")
    return {"status": "COMPLETE", "harness": trial.command(["git","rev-parse","HEAD"],env,HERE), "upstream":release, "postgres":pg_version,
            "pgbouncer":trial.command(["pgbouncer","--version"],env,rig), "workers":1, "threads":2, "concurrent_http":1,
            "timed_per_visit":10, "warmups_per_visit":2, "populations":out}


if __name__ == "__main__":
    print(json.dumps(main(Path(sys.argv[1]), Path(sys.argv[2])), separators=(",", ":")))
