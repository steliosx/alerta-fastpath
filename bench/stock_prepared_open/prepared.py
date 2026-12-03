"""Control-only protocol-prepared SQL. This is never imported by upstream Gunicorn."""

from contextlib import nullcontext
from functools import partial
import re
import sys
from time import perf_counter


def plan_summary(root):
    nodes = []
    def visit(n):
        nodes.append({k: n[k] for k in ("Node Type", "Relation Name", "Index Name", "Actual Rows", "Actual Loops") if k in n})
        for child in n.get("Plans", []):
            visit(child)
    visit(root)
    return {"nodes": nodes, "shared_hits": root.get("Shared Hit Blocks"), "shared_reads": root.get("Shared Read Blocks"),
            "open_index": any(n.get("Index Name") == "lab_open_customer" for n in nodes)}


def template(sql, literal):
    """Change only the exact captured single-tenant and optional single-status value."""
    matches = []
    def substitute(m):
        if m.group("tenant"):
            matches.append("tenant")
            return m.group("tenant") + "ANY(%s::text[])"
        if literal:
            return m.group()
        matches.append("status")
        return m.group("status") + "%s::text"
    pattern = r"""(?P<tenant>customer\s*=\s*)ANY\(ARRAY\['east'\]\)|(?P<status>"status"\s*=\s*)'(?:open|closed)'"""
    query, n = re.subn(pattern, substitute, sql, flags=re.I)
    if n != 2 or set(matches) != ({"tenant"} if literal else {"tenant", "status"}):
        raise ValueError("Different stock filter shape: " + sql)
    return query, tuple(matches)


def outcome(rows, route, expected):
    if route == "page":
        return [r[0] for r in rows] == expected["ids"]
    return dict(rows) == expected["severityCounts"]


def run(rig, env, direct_uri, start_pool, captured, truths):
    sys.path.insert(0, str(rig / "diagnostic-modules"))
    import psycopg
    from psycopg import sql

    def client(uri):
        c = psycopg.connect(uri, autocommit=True)
        c.prepared_max = None
        return c

    def execute(c, marker, query, slots, mode, role, status, route, explain):
        scope = ["east" if role == "east" else "absent"]
        args = [{"tenant": scope, "status": status}[k] for k in slots]
        with c.transaction():
            # The test setting is local to this transaction, including in transaction pooling.
            c.execute("SELECT set_config('plan_cache_mode', %s, true)", (mode,), prepare=False)
            start = perf_counter()
            rows = c.execute(marker + " " + query, args, prepare=True).fetchall()
            elapsed_ms = round(1000 * (perf_counter() - start), 3)
            if not outcome(rows, route, truths[(role, status, route)]):
                raise ValueError("Prepared request returned different rows: " + repr((role, status, route)))
            statement = c.execute("""SELECT name,generic_plans,custom_plans,pg_backend_pid(),from_sql
                                      FROM pg_prepared_statements WHERE starts_with(statement,%s)""",
                                  (marker,), prepare=False).fetchall()
            if len(statement) != 1 or statement[0][4]:
                raise ValueError("No unique protocol-level server prepared statement")
            name, generic, custom, pid, _ = statement[0]
            row = {"role": role, "status": status, "ms": elapsed_ms, "generic_plans": generic,
                   "custom_plans": custom, "pid": pid}
            if explain:
                # Same already-prepared statement on the same backend. Quote the observed
                # server name and values, including PgBouncer's internal prepared name.
                cmd = sql.SQL("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) EXECUTE {} ({})").format(
                    sql.Identifier(name), sql.SQL(",").join(map(sql.Literal, args)))
                parsed = c.execute(cmd, prepare=False).fetchone()[0][0]
                row["explain"] = dict(plan_summary(parsed["Plan"]), execution_ms=parsed["Execution Time"],
                                      planning_ms=parsed["Planning Time"])
            return row

    result = {}
    for transport in ("direct", "transaction"):
        with (start_pool() if transport == "transaction" else nullcontext(direct_uri)) as uri:
            cells = {}
            if transport == "transaction":
                q, slots = template(captured["east/open/page"]["page"]["sql"], False)
                single = partial(execute, marker="/*fp_desk_reassign*/", query=q, slots=slots, mode="force_custom_plan",
                                 role="east", status="open", route="page", explain=False)
                with client(uri) as c, client(uri) as holder:
                    first = single(c)
                    with holder.transaction():
                        pinned = holder.execute("SELECT pg_backend_pid()", prepare=False).fetchone()[0]
                        second = single(c)
                    if pinned != first["pid"] or first["pid"] == second["pid"]:
                        raise ValueError("Reassignment proof needs two distinct pool backends")
                    cells["reassignment"] = {"first_backend": first["pid"], "pinned_by_second_client": pinned,
                                             "second_backend": second["pid"], "same_scoped_ids": True}
            for route in ("page", "count"):
                target = "page" if route == "page" else "severity"
                for mode in ("force_custom_plan", "force_generic_plan", "auto"):
                    for shape in ("literal-open", "bound-open-first", "bound-closed-first", "literal-closed"):
                        if shape == "bound-closed-first" and mode != "auto":
                            continue
                        status = "closed" if shape == "literal-closed" else "open"
                        q, slots = template(captured["east/" + status + "/" + route][target]["sql"], shape.startswith("literal"))
                        if shape.startswith("literal"):
                            roles = ("east","none") if status == "open" else ("east",)
                            sequence = [("east", status)] * 8 + [(r, status) for r in roles] * 6
                        else:
                            seed = "closed" if shape == "bound-closed-first" else "open"
                            sequence = [("east", seed)] * 8 + [("east","open"),("east","closed"),("none","open")] * 6
                        key = "/".join((route, mode, shape))
                        marker = "/*fp_desk_" + "_".join((transport, route, mode, shape.replace("-","_"))) + "*/"
                        remaining = {v: max(i for i, x in enumerate(sequence) if x == v) for v in sequence}
                        with client(uri) as c:
                            samples = [execute(c, marker, q, slots, mode, r, s, route, i == remaining[(r, s)])
                                       for i, (r, s) in enumerate(sequence)]
                        cells[key] = {"samples": samples, "sql": q, "parameter_order": slots, "warmup": 8}
            result[transport] = cells
    return {"client": "psycopg", "version": psycopg.__version__, "libpq": psycopg.pq.version(),
            "wire_preparation": "prepare=True, pg_prepared_statements.from_sql=false",
            "timing": "One read plus client fetch. Local SET and metadata are outside each sample. EXPLAIN ANALYZE after the last matching value is a separate execution.",
            "cells": result}
