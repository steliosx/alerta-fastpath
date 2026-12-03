"""Compare optional retained-blackout indexes on isolated PostgreSQL and authenticated alert intake."""

import argparse
import ast
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from types import SimpleNamespace

from intake_policy_trial import CORE
from operator_shift import request, stable_id, worker
from pool_matrix import command, db_url, matrix

APP = "b8bd741adaecc9a5a2874ee0d7c83933a8f73173"
RELATIVE_BACKEND = "alerta/database/backends/postgres/base.py"
ORIGINAL_RETURN = "        return self._fetchone(select + ' LIMIT 1', vars(alert)) is not None"
# The shipped columns are NOT NULL timestamp WITHOUT time zone. Handle old inverted windows
# in the expression itself: index creation must also work on rows that can never match.
SPAN = "(CASE WHEN start_time < end_time THEN tsrange(start_time,end_time,'[)') ELSE 'empty'::tsrange END)"
INDEXES = {
    "stock": None,
    "time_btree": "(environment,end_time,start_time)",
    "event_btree": "(environment,event,end_time,start_time)",
    "interval_gist": f"USING gist ({SPAN})",
}

COMPOUND_INDEXES = {
    "stock": None,
    "event_btree": INDEXES["event_btree"],
    "event_resource_btree": "(environment,event,resource,end_time,start_time)",
    "coalesced_btree": "(environment,(coalesce(event,'')),(coalesce(resource,'')),end_time,start_time)",
}
COMPOUND_FILTER = "coalesce(event,'') IN ('',%(event)s) AND coalesce(resource,'') IN ('',%(resource)s)"
PAIR = "ARRAY[event,resource]"
PAIR_INDEXES = {
    "stock": None,
    "event_btree": INDEXES["event_btree"],
    "array_index_only": f"(environment,({PAIR}),end_time,start_time)",
    "array_lookup": f"(environment,({PAIR}),end_time,start_time)",
}
# An indexed pair has statistics on the combination itself. Independent per-column estimates
# can be large even when no rule has both fields unqualified. Null array elements are supported.
PAIR_FILTER = (
    "("
    + " OR ".join(
        f"{PAIR} = ARRAY[{event}::text,{resource}::text]"
        for event in ("NULL", "%(event)s")
        for resource in ("NULL", "%(resource)s")
    )
    + ")"
)
START = datetime(2026, 1, 15, 12)
HISTORICAL = datetime(2024, 2, 10, 12)
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)


@dataclass(frozen=True)
class Case:
    name: str
    event: str | None
    at: datetime
    customer: str = "west"
    suppressed: bool = False
    matches_unscoped: bool = False
    service: tuple = ("Desk", "Network")
    tags: tuple = ("policy", "shift")
    resource: str | None = "bo-sql-probe"


CASES = (
    Case("recent_miss", "NoSuchPolicy", START),
    Case("historical_miss", "NoSuchPolicy", HISTORICAL),
    Case("west_rare", "DeskWest", START, suppressed=True, matches_unscoped=True),
    Case("west_rare_east", "DeskWest", START, "east", matches_unscoped=True),
    Case("historical_global", "DeskHistory", HISTORICAL, "east", True, True),
    Case("global_common", "DeskFrequent", START, "east", True, True),
    Case("window_start", "DeskEdge", START, suppressed=True, matches_unscoped=True),
    Case("window_end", "DeskEdge", START + HOUR),
    Case("before_window", "DeskEdge", START - timedelta(milliseconds=1)),
    Case("zero_length", "DeskZero", START),
    Case("reversed_window", "DeskReverse", START),
    Case("service_mismatch", "DeskWest", START, service=("Network",)),
    Case("tags_mismatch", "DeskWest", START, tags=("shift",)),
)
WILDCARD_CASES = CASES + (
    Case("wildcard_term_east", "ScopedControl", START, "east", True, True, service=("Wildcard-Only",)),
    Case("wildcard_term_west", "ScopedControl", START, "west", False, True, service=("Wildcard-Only",)),
)


SQL_EDGE_CASES = (
    Case("empty_stored_event", "", START, suppressed=True, matches_unscoped=True, resource="sql-empty-event"),
    Case("empty_event_does_not_match_ordinary", "Another", START, resource="sql-empty-event"),
    Case(
        "empty_stored_resource", "ScopeEmptyRes", START, suppressed=True, matches_unscoped=True, resource=""
    ),
    Case("empty_resource_does_not_match_null", "ScopeEmptyRes", START, resource=None),
    Case("null_alert_event", None, START, "east", True, True, resource="sql-null-event"),
    Case("null_alert_event_wrong_customer", None, START, "west", False, True, resource="sql-null-event"),
    Case(
        "literal_punctuation", "disk_µ%/", START, suppressed=True, matches_unscoped=True, resource="node.[x]%"
    ),
    Case("different_punctuation", "disk_µ%/", START, resource="nodeX[x]abc"),
)


def optimized_export(original, variant="interval"):

    target = lookup_node(original)
    lines = original.splitlines(keepends=True)
    first, last = target.lineno - 1, target.end_lineno
    block = "".join(lines[first:last])
    if block.count(ORIGINAL_RETURN) != 1:
        raise ValueError("Pinned original blackout lookup did not match")
    # Drivers receive naive UTC datetimes from the ordinary JSON parser. A timezone-aware
    # plugin datetime can have different comparison semantics at a local DST transition.
    extra = (
        "        if type(alert.create_time) is datetime and alert.create_time.tzinfo is None:\n"
        f'            select += " AND {SPAN} @> %(create_time)s::timestamp"\n'
    )
    if variant in ("coalesced", "array_lookup"):
        # With the coalesced key an empty string shares the wildcard bucket; the original
        # equality still decides the match. The array key distinguishes NULL from empty text.
        prefilter = COMPOUND_FILTER if variant == "coalesced" else PAIR_FILTER
        extra = (
            "        if type(alert.event) in (str, type(None)) and type(alert.resource) in (str, type(None)):\n"
            f'            select += " AND {prefilter}"\n'
        )
    elif variant != "interval":
        raise ValueError("Unknown disposable source variant")
    return (
        "".join(lines[:first])
        + block.replace(ORIGINAL_RETURN, extra + ORIGINAL_RETURN)
        + "".join(lines[last:])
    )


def lookup_node(source):
    return next(
        node
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.FunctionDef) and node.name == "is_blackout_period"
    )


def lookup_callable(source):
    """Use the real source method to capture its SQL, including the CUSTOMER_VIEWS branch."""
    program = ast.Module(body=[lookup_node(source)], type_ignores=[])
    scope = {"datetime": datetime, "current_app": SimpleNamespace(config={})}
    exec(compile(program, "<pinned-blackout-method>", "exec"), scope)
    return scope


def emitted(scope, case, views):
    result = []
    alert = SimpleNamespace(
        create_time=case.at,
        environment="Development",
        resource=case.resource,
        service=list(case.service),
        event=case.event,
        group="Desk",
        tags=list(case.tags),
        origin="desk-lab",
        customer=case.customer,
    )
    scope["current_app"].config["CUSTOMER_VIEWS"] = views
    scope["is_blackout_period"](
        SimpleNamespace(_fetchone=lambda sql, params: result.append((sql, params))), alert
    )
    if len(result) != 1 or not result[0][0].strip().endswith("LIMIT 1"):
        raise ValueError("Missing real scoped existence lookup")
    return result[0]


def install(shape, size, cur, compound):
    historical_start = "timestamp '2023-01-01' + i * interval '13 minutes'"
    if shape in ("overlapping", "wildcard_overlap"):
        start = f"CASE WHEN mod(i,10) < 8 THEN timestamp '2023-01-01' ELSE {historical_start} END"
        end = f"CASE WHEN mod(i,10) < 8 THEN timestamp '2028-01-01' ELSE {historical_start} + interval '3 hours' END"
    else:
        # Mostly completed windows, plus scheduled and currently active rules.
        start = (
            f"CASE WHEN mod(i,20)=0 THEN timestamp '2026-01-20' + (mod(i,400))*interval '1 hour' "
            f"WHEN mod(i,100)=1 THEN timestamp '2026-01-15 11:30' ELSE {historical_start} END"
        )
        end = f"({start}) + interval '3 hours'"
    wildcard = "mod(i,5)<2" if shape == "wildcard_overlap" else "mod(i,401)=0"
    unrelated_resource = (
        "'unrelated-' || mod(i,32767)" if shape == "wildcard_overlap" else "'unrelated-resource'"
    )
    cur.execute(
        f"""
        INSERT INTO blackouts(id,priority,environment,resource,service,event,tags,customer,start_time,end_time)
        SELECT md5('fill-'||i),4,CASE WHEN mod(i,5)=0 THEN 'Production' ELSE 'Development' END,
               CASE WHEN {wildcard} THEN {unrelated_resource} END,ARRAY['Desk'],
               CASE WHEN {wildcard} THEN NULL WHEN mod(i,17)=0 THEN 'DeskFrequent' ELSE 'Noise-'||(mod(i,10007)) END,
               ARRAY['policy'],CASE WHEN mod(i,7)=0 THEN NULL WHEN mod(i,3)=0 THEN 'east' ELSE 'west' END,
               {start},{end} FROM generate_series(1,%s) AS i""",
        (size,),
    )
    specials = [
        ("west-scoped", "DeskWest", "west", START - HOUR, START + HOUR, ["Desk"], ["policy"]),
        ("global-history", "DeskHistory", None, HISTORICAL - DAY, HISTORICAL + DAY, None, []),
        ("global-frequent", "DeskFrequent", None, START - DAY, START + DAY, [], None),
        ("boundary", "DeskEdge", None, START, START + HOUR, None, None),
        ("empty-window", "DeskZero", None, START, START, None, None),
        ("inverted-window", "DeskReverse", None, START + HOUR, START - HOUR, None, None),
    ]
    if shape == "wildcard_overlap":
        specials.append(
            ("wildcard-control", None, "east", START - HOUR, START + HOUR, ["Wildcard-Only"], None)
        )
    cur.executemany(
        """INSERT INTO blackouts (id,priority,environment,event,customer,start_time,end_time,service,tags)
                       VALUES (%s,4,'Development',%s,%s,%s,%s,%s,%s)""",
        specials,
    )
    if compound:
        cur.executemany(
            """INSERT INTO blackouts (id,priority,environment,event,resource,customer,start_time,end_time)
                           VALUES (%s,4,'Development',%s,%s,%s,%s,%s)""",
            [
                (ident, event, resource, customer, START - HOUR, START + HOUR)
                for ident, event, resource, customer in (
                    ("legacy-empty-event", "", "sql-empty-event", "west"),
                    ("legacy-empty-resource", "ScopeEmptyRes", "", None),
                    ("nullable-event-control", None, "sql-null-event", "east"),
                    ("literal-punctuation", "disk_µ%/", "node.[x]%", None),
                )
            ],
        )
    cur.execute("VACUUM (ANALYZE) blackouts")


def end_lsn(cur):
    cur.execute("SELECT pg_current_wal_insert_lsn()")
    return cur.fetchone()[0]


def wal_since(cur, before):
    cur.execute("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)", (before,))
    return int(cur.fetchone()[0])


def ddl(cur, index):
    cur.execute("CHECKPOINT")
    before = end_lsn(cur)
    started = perf_counter()
    if index:
        cur.execute("CREATE INDEX blackout_trial ON blackouts " + index)
    elapsed = (perf_counter() - started) * 1000
    wal = wal_since(cur, before)
    if index:
        cur.execute("SELECT pg_relation_size('blackout_trial')")
        size = cur.fetchone()[0]
    else:
        size = 0
    cur.execute("ANALYZE blackouts")
    return dict(build_ms=round(elapsed, 3), build_wal_bytes=wal, index_bytes=size)


def plans_and_outcomes(cur, scope, cases):
    checks = {}
    plans = {}
    for case in cases:
        for views in (True, False):
            sql, params = emitted(scope, case, views)
            before, _ = sql.rsplit("LIMIT 1", 1)
            cur.execute(before.replace("SELECT 1", "SELECT id", 1) + " ORDER BY id", params)
            ids = [r[0] for r in cur.fetchall()]
            if bool(ids) != (case.suppressed if views else case.matches_unscoped):
                raise ValueError("Wrong rule IDs for " + case.name + " views=" + str(views))
            checks[case.name + ("/scoped" if views else "/all")] = {
                "count": len(ids),
                "sha256": sha256(json.dumps(ids, separators=(",", ":")).encode()).hexdigest(),
            }
            if views:
                cur.execute("EXPLAIN (ANALYZE,BUFFERS,TIMING OFF,FORMAT JSON) " + sql, params)
                root = cur.fetchone()[0][0]
                nodes = []

                def walk(p):
                    nodes.append(
                        {
                            k: p[k]
                            for k in ("Node Type", "Index Name", "Actual Rows", "Rows Removed by Filter")
                            if k in p
                        }
                    )
                    for child in p.get("Plans", []):
                        walk(child)

                walk(root["Plan"])
                p = root["Plan"]
                plans[case.name] = {
                    "shared_hits": p["Shared Hit Blocks"],
                    "shared_reads": p["Shared Read Blocks"],
                    "execution_ms": root["Execution Time"],
                    "nodes": nodes,
                }
    return checks, plans


def payload(case, i):
    name = f"bo-{case.name}-{i}"
    return dict(
        id=stable_id(name),
        resource=name,
        event=case.event,
        severity="major",
        environment="Development",
        service=list(case.service),
        tags=list(case.tags),
        group="Desk",
        origin="desk-lab",
        createTime=case.at.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
    )


def intake(port, keys, cur, samples, cases):
    expected = {}
    timings = {c.name: [] for c in cases}
    for i in range(-1, samples):
        # Rotate the first policy shape so cold/warm pools do not systematically favor a case.
        move = i % len(cases)
        for case in cases[move:] + cases[:move]:
            body = payload(case, i)
            start = perf_counter()
            code, response = request(port, keys[case.customer], "POST", "/alert", body)
            ms = (perf_counter() - start) * 1000
            if case.suppressed:
                if code != 202 or response.get("id") != body["id"]:
                    raise ValueError(f"{case.name}: expected scoped suppression, HTTP {code}")
            else:
                row = response.get("alert", {})
                signature = (body["id"], body["id"], case.customer, "open", 0, case.event)
                returned = tuple(
                    row.get(k)
                    for k in ("id", "lastReceiveId", "customer", "status", "duplicateCount", "event")
                )
                if code != 201 or returned != signature:
                    raise ValueError(f"{case.name}: unexpected accepted receipt, HTTP {code}")
                expected[body["resource"]] = signature
            if i >= 0:
                timings[case.name].append(round(ms, 3))
    cur.execute("""SELECT resource,id,last_receive_id,customer,status,duplicate_count,event FROM alerts
                   WHERE left(resource,3)='bo-' ORDER BY resource""")
    actual = {row[0]: row[1:] for row in cur.fetchall()}
    if actual != expected:
        raise ValueError("Durable HTTP outcomes differed from expected identities, customers, or suppression")
    return dict(
        samples_ms=timings,
        admitted=len(actual),
        suppressed=(samples + 1) * len(cases) - len(actual),
        state_sha256=sha256(json.dumps(sorted(actual.items()), separators=(",", ":")).encode()).hexdigest(),
    )


def lifecycle(cur, n=1024):
    cur.execute("CHECKPOINT")
    result = {}
    for name, sql in (
        (
            "insert",
            """INSERT INTO blackouts(id,priority,environment,event,customer,start_time,end_time)
                      SELECT 'write-'||i,4,'Development','WriteProbe','west',
                             timestamp '2026-01-15' + interval '1 minute'*i,
                             timestamp '2026-01-16' + interval '1 minute'*i FROM generate_series(1,%s) i""",
        ),
        (
            "reschedule",
            """UPDATE blackouts SET end_time=end_time+interval '15 minutes',event='Edited'
                          WHERE id=ANY(SELECT 'write-'||i FROM generate_series(1,%s) i)""",
        ),
        ("delete", """DELETE FROM blackouts WHERE id=ANY(SELECT 'write-'||i FROM generate_series(1,%s) i)"""),
    ):
        before = end_lsn(cur)
        stamp = perf_counter()
        cur.execute(sql, (n,))
        ms = (perf_counter() - stamp) * 1000
        if cur.rowcount != n:
            raise ValueError("Incomplete policy " + name)
        result[name] = dict(rows=n, elapsed_ms=round(ms, 3), wal_bytes=wal_since(cur, before))
    return result


def arm_order(rep, indexes=INDEXES):
    order = tuple(indexes)
    return order if rep % 2 == 0 else order[::-1]


def experiment(args, lab, env, admin, cmd, sql, baseline, driver):
    import psycopg2

    def connect(db):
        conn = psycopg2.connect(db_url(db, lab), user=env["PGUSER"], password=env["PGPASSWORD"])
        conn.autocommit = True
        return closing(conn)

    ordinary = lab / "baseline"
    variant = {"compound": "coalesced", "pairs": "array_lookup"}.get(args.profile, "interval")
    folder = lab / variant
    shutil.copytree(ordinary, folder, symlinks=True)
    old = (ordinary / RELATIVE_BACKEND).read_text()
    modified = optimized_export(old, variant)
    (folder / RELATIVE_BACKEND).write_text(modified)
    texts = {"stock": old, variant: modified}
    scopes = {name: lookup_callable(source) for name, source in texts.items()}
    sources = {"stock": ordinary, variant: folder}
    keys = {}
    for tenant in ("west", "east"):
        keys[tenant] = command(
            [
                str(Path(sys.executable).parent / "alertad"),
                "key",
                "--force",
                "--username",
                "bench@example.invalid",
                "--scope",
                "write:alerts",
                "--scope",
                "read:alerts",
                "--customer",
                tenant,
                "--duration",
                "3600",
            ],
            dict(env, DATABASE_URL=db_url("seed", lab), PYTHONPATH=str(ordinary)),
            lab,
        )
    phases = []
    wildcard = args.profile != "retained"
    field_controls = args.profile in ("compound", "pairs")
    shapes = ("wildcard_overlap",) if wildcard else ("retained", "overlapping")
    cases = WILDCARD_CASES if wildcard else CASES
    indexes = {"compound": COMPOUND_INDEXES, "pairs": PAIR_INDEXES}.get(args.profile, INDEXES)
    sql_cases = cases + SQL_EDGE_CASES if field_controls else cases
    rule_total = args.rules + 6 + int(wildcard) + (4 if field_controls else 0)
    distributions = {}
    for shape in shapes:
        cmd("createdb", "-T", "seed", "rules")
        try:
            with connect("rules") as conn, conn.cursor() as cur:
                install(shape, args.rules, cur, field_controls)
                cur.execute("SELECT count(*),count(*) FILTER (WHERE start_time>=end_time) FROM blackouts")
                counts = cur.fetchone()
                cur.execute(
                    "SELECT count(*) FILTER (WHERE event IS NULL),count(*) FILTER (WHERE customer IS NULL),"
                    "count(*) FILTER (WHERE start_time<=%s AND end_time>%s) FROM blackouts",
                    (START, START),
                )
                event_wildcards, global_rules, active = cur.fetchone()
                distributions[shape] = dict(
                    event_wildcards=event_wildcards, global_rules=global_rules, active_at_recent_time=active
                )
            if counts != (rule_total, 2):
                raise ValueError("Incomplete seed or invalid rule branches")
            signatures = None
            for rep in range(args.repetitions):
                for arm in arm_order(rep, indexes):
                    cmd("createdb", "-T", "rules", "shift")
                    try:
                        mode = {
                            "interval_gist": "interval",
                            "coalesced_btree": "coalesced",
                            "array_lookup": "array_lookup",
                        }.get(arm, "stock")
                        source = sources[mode]
                        with connect("shift") as conn, conn.cursor() as cur:
                            build = ddl(cur, indexes[arm])
                            checks, plans = plans_and_outcomes(cur, scopes[mode], sql_cases)
                            opts = f"PLUGINS={CORE!r}\nCUSTOMER_VIEWS=True\nNOTIFICATION_BLACKOUT=False\nFWD_DESTINATIONS=[]"
                            with worker(lab, env, source, admin, "retained-blackout", opts) as port:
                                http = intake(port, keys, cur, args.samples, cases)
                            writes = lifecycle(cur)
                        observed = (checks, http["state_sha256"])
                        if signatures is not None and signatures != observed:
                            raise ValueError("A candidate changed a matched rule or stored alert")
                        signatures = observed
                        phases.append(
                            dict(
                                shape=shape,
                                arm=arm,
                                repetition=rep + 1,
                                build=build,
                                rules=checks,
                                plans=plans,
                                http=http,
                                policy_writes=writes,
                            )
                        )
                        print(f"Passed {shape} {arm} order {rep + 1}", file=sys.stderr, flush=True)
                    finally:
                        cmd("dropdb", "shift")
        finally:
            cmd("dropdb", "rules")
    return dict(
        verdict="PASS",
        application=baseline,
        driver=driver,
        postgres=cmd("postgres", "--version"),
        input_rules_per_shape=rule_total,
        distributions=distributions,
        vendor_fixtures=False,
        cases=[c.name for c in cases],
        sql_cases=[c.name for c in sql_cases],
        source_sha256={k: sha256(v.encode()).hexdigest() for k, v in texts.items()},
        indexes=indexes,
        http_samples_per_case=args.samples,
        phases=phases,
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--disposable-local", action="store_true", required=True)
    p.add_argument("--rules", type=int, choices=(1000, 100000), default=100000)
    p.add_argument("--samples", type=int, choices=(2, 24), default=24)
    p.add_argument("--repetitions", type=int, choices=(1, 2), default=2)
    profiles = p.add_mutually_exclusive_group()
    profiles.add_argument(
        "--wildcard-overlap",
        dest="profile",
        action="store_const",
        const="wildcard",
        help="Use the 40% wildcard-event overlapping distribution",
    )
    profiles.add_argument(
        "--compound",
        dest="profile",
        action="store_const",
        const="compound",
        help="Compare compound event and resource B-trees on wildcard-heavy rules",
    )
    profiles.add_argument(
        "--array-lookup",
        dest="profile",
        action="store_const",
        const="pairs",
        help="Test nullable event/resource pairs on the same wildcard control",
    )
    p.set_defaults(profile="retained")
    args = p.parse_args()
    args.rows = 1000
    with TemporaryDirectory(prefix="fp-blackout-") as d:
        report = matrix(Path(d), args, experiment=lambda *vals: experiment(args, *vals), baseline=APP)
    print(json.dumps(report, separators=(",", ":")))


if __name__ == "__main__":
    main()
