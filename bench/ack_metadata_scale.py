"""Qualify the ACK metadata guard's predicate, buffers and prefix behaviour in disposable PostgreSQL."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from pool_matrix import ROOT, matrix, row_id, seed_sql

COLLATIONS = {
    "libc-c": ("--locale-provider=libc", "--locale=C"),
    "libc-c-utf8": ("--locale-provider=libc", "--locale=C.UTF-8"),
    "libc-en-us": ("--locale-provider=libc", "--locale=en_US.utf8"),
    "icu-en-us": ("--locale-provider=icu", "--locale=C", "--icu-locale=en-US"),
}
TREATMENTS = ("primary_only", "with_pattern_index")
MODES = ("force_custom_plan", "force_generic_plan")
ARG_TYPES = "(text,text,text,text[],jsonb,text)"
SLOTS = dict(id="$1", prefix="$2", like_id="$2", customer="$3", tags="$4", attrs="$5")
OPTIONAL_INDEX = "CREATE INDEX alerts_id_pattern ON alerts (id text_pattern_ops);"
LEGACY_SUFFIXES = ("-legacy", "0", "\u200b", "\U0010ffffx")
MISSING = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
ORPHAN = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"


def capture(source):
    sys.path.insert(0, str(source))
    import alerta
    from flask import Flask
    from alerta.database.backends.postgres import Backend
    from alerta.models.alert import Alert
    from alerta.utils.api import action_metadata_snapshot, action_metadata_unchanged

    if Path(alerta.__file__).resolve().parent != source / "alerta":
        raise RuntimeError("Wrong backend source")
    backend = Backend()
    queries = {}
    def save(name, result):
        def recorder(sql, bindings, **kw):
            placeholders = set(re.findall(r"%\((\w+)\)s", sql))
            if set(bindings) != placeholders:
                raise ValueError(f"Unexpected parameters for {name}")
            queries[name] = sql.strip()
            return result
        return recorder

    app = Flask("ack-scale")
    app.config.from_object("alerta.settings")
    with app.app_context():
        alert = Alert("node", "load", id=row_id(1), customer="acme", tags=["desk"], attributes={"open": True})
    with patch.object(backend, "_fetchone", save("guard", None)):
        if backend.action_metadata_matches(alert):
            raise RuntimeError("Expected the empty guard readback to fall through")
    with patch.object(backend, "_updateone", save("tag_update", None)):
        backend.tag_alert(alert.id, alert.tags)
    with patch.object(backend, "_updateone", save("attr_update", SimpleNamespace(attributes={}))):
        backend.update_attributes(alert.id, {}, alert.attributes)

    app.config["FASTPATH_SKIP_UNCHANGED_ACTION_METADATA"] = False
    with app.app_context(), patch("alerta.utils.api.db") as database:
        snap = action_metadata_snapshot(alert)
        if snap is not None or action_metadata_unchanged(alert, snap):
            raise RuntimeError("Disabled guard accepted a snapshot")
        database.action_metadata_matches.assert_not_called()
    return queries


def qualify_statements(raw):
    def bind(sql):
        return re.sub(r"%\((\w+)\)s", lambda m: SLOTS[m[1]], sql)

    statements = {key: bind(query) for key, query in raw.items()}
    where = []
    for key in ("tag_update", "attr_update"):
        match = re.fullmatch(r"UPDATE\s+alerts\b.*?\bWHERE\s+(.+?)\s+RETURNING\s+.+", statements[key],
                             re.IGNORECASE | re.DOTALL)
        if not match:
            raise ValueError(f"Could not isolate the current {key} predicate")
        where.append(match[1].strip())
    if where[0] != where[1]:
        raise ValueError("Legacy tag and attribute writes use different predicates")
    # Requiring both metadata columns makes the read visit the heap, like a write.
    statements["legacy_read"] = "SELECT id, tags, attributes FROM alerts WHERE " + where[0]
    fragment = "id LIKE $2 AND id <> $1"
    if statements["guard"].count(fragment) != 1:
        raise ValueError("The guard's prefix check changed")
    # A separate experiment. In a deterministic collation the literal ASCII UUID
    # must match byte-for-byte; keep the LIKE and exclusion as residual checks.
    statements["bounded_pattern"] = statements["guard"].replace(
        fragment, "id ~>=~ $1 AND id ~<~ $6 AND " + fragment)
    statements["bounded_primary_c"] = statements["guard"].replace(
        fragment, "id >= $1 AND id < $6 AND " + fragment)
    return statements


def params(ident, tenant=None, tags=(), attrs=None):
    if not re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", ident):
        raise ValueError("Only a canonical lowercase UUID has this bytewise upper bound")
    upper = ident[:-1] + chr(ord(ident[-1]) + 1)
    return ident, ident + "%", tenant, list(tags), json.dumps({} if attrs is None else attrs), upper


def scenarios():
    one = row_id(1)
    scoped = row_id(2)
    ambiguous = row_id(3)
    return {
        "eligible": (params(one), True, [one]),
        "eligible_scoped": (params(scoped, "acme", ["desk"], {"open": True}), True, [scoped]),
        "foreign_customer": (params(scoped, "west", ["desk"], {"open": True}), False, [scoped]),
        "stale_metadata": (params(scoped, "acme", ["desk"], {"open": 1}), False, [scoped]),
        "cross_tenant_prefix": (params(ambiguous), False, [ambiguous] + [ambiguous + suffix for suffix in LEGACY_SUFFIXES]),
        "null_tags": (params(row_id(4)), False, [row_id(4)]),
        "null_attributes": (params(row_id(5)), False, [row_id(5)]),
        "missing": (params(MISSING), False, []),
        "only_longer": (params(ORPHAN), False, [ORPHAN + "-legacy"]),
    }


def seed(cur, rows, schema):
    cur.execute(schema)
    sql = seed_sql(rows)
    if sql.count(OPTIONAL_INDEX) != 1:
        raise RuntimeError("The pool fixture's index definition changed")
    cur.execute(sql.replace(OPTIONAL_INDEX, ""))
    cur.execute("UPDATE alerts SET customer='acme', tags=ARRAY['desk'], attributes=%s::jsonb WHERE id=%s",
                ('{"open":true}', row_id(2)))
    cur.execute("UPDATE alerts SET tags=NULL WHERE id=%s", (row_id(4),))
    cur.execute("UPDATE alerts SET attributes=NULL WHERE id=%s", (row_id(5),))
    legacy = [row_id(3) + s for s in LEGACY_SUFFIXES] + [ORPHAN + "-legacy"]
    for ident in legacy:
        insert_legacy(cur, ident)
    cur.execute("VACUUM ANALYZE alerts")


def insert_legacy(cur, ident):
    cur.execute("""INSERT INTO alerts (id,resource,event,customer,tags,attributes)
                   VALUES (%s,%s,'Legacy','other','{}','{}')""", (ident, ident))


def execute(cur, name, args, prefix=""):
    cur.execute(prefix + "EXECUTE " + name + "(" + ",".join(["%s"] * len(args)) + ")", args)
    return cur.fetchall()


def plan_facts(explained):
    root = explained[0][0][0]["Plan"]
    scans = []
    def visit(node):
        if "Scan" in node["Node Type"]:
            scans.append({field: node[field] for field in ("Node Type", "Index Name", "Index Cond", "Relation Name",
                          "Actual Rows", "Actual Loops", "Rows Removed by Filter", "Shared Hit Blocks",
                          "Shared Read Blocks") if field in node})
        for child in node.get("Plans", []):
            visit(child)
    visit(root)
    return {"node": root["Node Type"], "shared_hit_blocks": root.get("Shared Hit Blocks"),
            "shared_read_blocks": root.get("Shared Read Blocks"), "scans": scans}


def treatment(cur, statements, collation):
    # The ordinary PK range relies on the database column's bytewise order.
    # Only the explicitly created libc C database qualifies here.
    statements = {name: sql for name, sql in statements.items()
                  if name != "bounded_primary_c" or collation == "libc-c"}
    guard_names = [name for name in statements if name == "guard" or name.startswith("bounded_")]
    cur.execute("SELECT indexname FROM pg_indexes WHERE schemaname=current_schema AND tablename='alerts' ORDER BY 1")
    indexes = [row[0] for row in cur.fetchall()]
    for name, sql in statements.items():
        cur.execute(f"PREPARE {name}{ARG_TYPES} AS {sql}")
    modes, previous = {}, {}
    for mode in MODES:
        cur.execute("SET plan_cache_mode = " + mode)
        checks, plans = {}, {}
        for label, (args, expected, matches) in scenarios().items():
            selected = sorted(row[0] for row in execute(cur, "legacy_read", args))
            if selected != sorted(matches):
                raise ValueError(f"{mode}/{label}: legacy selector has the wrong matches")
            for name in guard_names:
                if execute(cur, name, args) != ([(1,)] if expected else []):
                    raise ValueError(f"{mode}/{label}: {name} returned the wrong eligibility")
            checks[label] = {"eligible": expected, "legacy_matches": len(selected)}
            if label in ("eligible", "cross_tenant_prefix", "missing"):
                plans[label] = {}
                for name in (*guard_names, "legacy_read", "tag_update", "attr_update"):
                    # EXPLAIN of original writes is planner-only. Only SELECTs execute.
                    explain = ("EXPLAIN (FORMAT JSON) " if name.endswith("_update") else
                               "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ")
                    plans[label][name] = plan_facts(execute(cur, name, args, explain))
        cur.execute("""SELECT name,generic_plans,custom_plans FROM pg_prepared_statements
                       WHERE name=ANY(%s) ORDER BY name""", (list(statements),))
        counters = {name: {"generic": g, "custom": c} for name, g, c in cur.fetchall()}
        verify_mode(mode, counters, previous, [*guard_names, "legacy_read"])
        previous = counters
        modes[mode] = {"checks": checks, "plans": plans, "cumulative_uses": counters}
    cur.execute("DEALLOCATE ALL")
    cur.execute("RESET plan_cache_mode")
    return {"indexes": indexes, "modes": modes}


def verify_mode(mode, counters, previous, names):
    chosen, other = ("generic", "custom") if mode == "force_generic_plan" else ("custom", "generic")
    for name in names:
        prior = previous.get(name, {"generic": 0, "custom": 0})
        if counters[name][chosen] <= prior[chosen] or counters[name][other] != prior[other]:
            raise ValueError(f"{name}: prepared plan counters disagree with {mode}")


def visibility(connect, statements):
    ident = row_id(6)
    args = params(ident)
    outcomes = {}
    for isolation in ("READ COMMITTED", "REPEATABLE READ"):
        with closing(connect()) as reader, closing(connect()) as writer:
            reader.set_session(isolation_level=isolation, readonly=True)
            with reader.cursor() as r, writer.cursor() as w:
                r.execute(f"PREPARE observed{ARG_TYPES} AS " + statements["guard"])
                before = bool(execute(r, "observed", args))
                insert_legacy(w, ident + "-foreign")
                uncommitted = bool(execute(r, "observed", args))
                writer.commit()
                committed = bool(execute(r, "observed", args))
                reader.commit()
                fresh = bool(execute(r, "observed", args))
                if (before, uncommitted, committed, fresh) != (True, True, isolation == "REPEATABLE READ", False):
                    raise ValueError(f"Unexpected snapshot visibility for {isolation}")
                w.execute("DELETE FROM alerts WHERE id=%s", (ident + "-foreign",))
                writer.commit()
                outcomes[isolation] = {"before": before, "uncommitted": uncommitted,
                                      "after_other_commit": committed, "fresh_transaction": fresh}
    return outcomes


def run(args):
    import psycopg2

    def experiment(lab, env, key, cmd, sql, baseline, head):
        src = lab / "baseline"
        raw = subprocess.check_output([sys.executable, "-I", "-B", __file__, "--capture", str(src)], text=True)
        statements = qualify_statements(json.loads(raw))
        schema = (src / "alerta/sql/schema.sql").read_text()
        results = {}
        for name in args.collations:
            db = "ack_scale"
            cmd("createdb", "--template=template0", "--encoding=UTF8", *COLLATIONS[name], db)
            try:
                def connect():
                    return psycopg2.connect(dbname=db, host=env["PGHOST"], port=env["PGPORT"],
                        user=env["PGUSER"], password=env["PGPASSWORD"],
                        options="-c statement_timeout=60000 -c lock_timeout=2000")
                with closing(connect()) as conn:
                    conn.autocommit = True
                    with conn.cursor() as cur:
                        seed(cur, args.rows, schema)
                        cur.execute("""SELECT datlocprovider,datcollate,COALESCE(to_jsonb(d)->>'datlocale',
                            to_jsonb(d)->>'daticulocale'),datcollversion
                            FROM pg_database d WHERE datname=current_database()""")
                        provider, collate, locale, version = cur.fetchone()
                        result = {"provider": provider, "lc_collate": collate, "provider_locale": locale,
                                  "collation_version": version}
                        for variant in TREATMENTS:
                            if variant == "with_pattern_index":
                                cur.execute(OPTIONAL_INDEX)
                            result[variant] = treatment(cur, statements, name)
                        result["snapshot_visibility"] = visibility(connect, statements)
                        results[name] = result
            finally:
                cmd("dropdb", db)
        return {"source": baseline, "postgres": cmd("postgres", "--version"), "seed_alerts": args.rows,
                "flag_off_calls_to_guard": 0, "statements": statements, "collations": results,
                "method": "Disposable databases use deterministic default collations. Both plan modes are "
                          "forced and selections are checked before EXPLAIN. SELECT buffer counts are warm, "
                          "not timings or estimated write costs. Original writes receive planner-only EXPLAIN. "
                          "The byte-range with residual LIKE is an isolated candidate, using text_pattern_ops "
                          "on the optional index. A separate ordinary PK range is tried only with libc C. "
                          "Concurrent checks observe snapshots; they do not lock prefixes."}

    source = subprocess.check_output(["git", "-C", ROOT, "rev-parse", "--verify",
                                      args.source_commit + "^{commit}"], text=True).strip()
    with tempfile.TemporaryDirectory(prefix="fp-ack-scale-") as directory:
        # matrix supplies a private cluster plus exact Git export. Each collated
        # database uses its own template0 seed; its bootstrap database needs only one row.
        return matrix(Path(directory), SimpleNamespace(rows=1), experiment=experiment, baseline=source)


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "--capture":
        print(json.dumps(capture(Path(sys.argv[2]).resolve())))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable-local", action="store_true", required=True)
    parser.add_argument("--source-commit", default="HEAD")
    parser.add_argument("--rows", type=int, choices=(1000, 100000), default=100000)
    parser.add_argument("--collations", nargs="+", choices=tuple(COLLATIONS), default=list(COLLATIONS))
    print(json.dumps(run(parser.parse_args()), indent=2))


if __name__ == "__main__":
    main()
