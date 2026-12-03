"""Compare the flapping and standing summaries with two proposals on a disposable cluster.

The existing statements multiply every alert by its services and by its severity
history entries before they group. Proposal "read_time" replaces the entry rows
with a number: a correlated count over the alert's history, written one time in
a subquery. PostgreSQL can put that subquery into the outer statement and then
computes the count again at each place that uses the number (a 1,000-alert run
on PostgreSQL 18.6 showed three and four count subplans with 1,000, 814 and 814
executions), so the text does not make it one count for each alert. The trial
records the executions of each subplan and of each scan of the history from
the plan. Proposal "read_once" is the same text with OFFSET 0 at the end of the
subquery, which PostgreSQL does not put into the outer statement; whether that
gives one count for each matching alert is for the recorded executions to show,
not for this text. Proposal "counted" reads the number from a lab table that a
trigger keeps current. Every form must return the
same groups, the same numbers and the same order of sort keys, before and after
a fixed set of appends, late entries, tenant transfers, group changes and deletions.
"""

import argparse
from collections import Counter
from datetime import datetime
import json
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess
import sys
import tarfile
import tempfile


ROOT = Path(__file__).resolve().parents[1]
PORT = 17442  # Unix socket in a new private directory for each invocation
TOPN = 10
HISTORY_LIMIT = 100  # The default that add_history() applies; the trial fails if the source differs.
EXPLAIN = "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) "
SIZES = (1000, 100000)
FORMS = ("existing", "read_time", "read_once", "counted")
STORAGE_FREE = ("read_time", "read_once")  # Checked on both clones
APPENDS = 64  # One commit each, spread over distinct alerts
DUPLICATES = 64  # One commit each, with no new history entry
BUSY_APPENDS = 120  # One commit each on one alert, so entries pass the history limit

# name -> (request parameters, customers of the caller)
CASES = {
    "admin_all": ({}, None),
    "admin_production": ({"environment": "Production"}, None),
    "tenant_acme": ({}, ["acme"]),
    "admin_by_environment": ({"group-by": "environment"}, None),
    "tenant_by_service": ({"group-by": "svc"}, ["acme"]),
}

READ_TIME = "(SELECT alerts.*, (SELECT count(*) FROM UNNEST (history) hist WHERE hist.type='severity') AS n" \
            " FROM alerts WHERE {where})"
# No storage. OFFSET 0 changes no row; it keeps the subquery, and so the count, in one place of the plan.
READ_ONCE = READ_TIME[:-1] + " OFFSET 0)"
COUNTED = "(SELECT alerts.*, lab_alert_severity.n FROM alerts" \
          " JOIN lab_alert_severity ON lab_alert_severity.alert_id = alerts.id WHERE {where})"

FLAPPING = """
    SELECT {group} AS {label}, SUM(n)::bigint AS count,
           SUM(duplicate_count::bigint * n)::bigint AS duplicate_count,
           array_agg(DISTINCT environment) AS environments, array_agg(DISTINCT svc) AS services,
           array_agg(DISTINCT ARRAY[topn.id, resource]) AS resources
      FROM {source} topn, UNNEST (service) svc
     WHERE n > 0
  GROUP BY {group}
  ORDER BY count DESC
"""

STANDING = """
    SELECT {group} AS {label}, SUM(n)::bigint AS count,
           SUM(duplicate_count::bigint * n)::bigint AS duplicate_count,
           SUM((last_receive_time - create_time) * n) AS life_time,
           array_agg(DISTINCT environment) AS environments, array_agg(DISTINCT svc) AS services,
           array_agg(DISTINCT ARRAY[topn.id, resource]) AS resources
      FROM {source} topn, UNNEST (service) svc
     WHERE n > 0
  GROUP BY {group}
  ORDER BY life_time DESC
"""

# The table holds a number only. The alert's own history stays the authority,
# and the trigger counts the complete new array, so an entry that the history
# limit removes is removed from the number in the same commit.
COUNT_TABLE = """
CREATE TABLE lab_alert_severity(alert_id text PRIMARY KEY REFERENCES alerts(id) ON DELETE CASCADE,
    n bigint NOT NULL);
CREATE FUNCTION lab_alert_severity_count() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO lab_alert_severity
        SELECT NEW.id, count(*) FROM unnest(NEW.history) h WHERE h.type = 'severity'
        ON CONFLICT (alert_id) DO UPDATE SET n = excluded.n
            WHERE lab_alert_severity.n IS DISTINCT FROM excluded.n;
    RETURN NEW;
END $$;
INSERT INTO lab_alert_severity
    SELECT a.id, (SELECT count(*) FROM unnest(a.history) h WHERE h.type = 'severity') FROM alerts a;
CREATE TRIGGER lab_alert_severity_sync AFTER INSERT OR UPDATE OF history ON alerts
    FOR EACH ROW EXECUTE FUNCTION lab_alert_severity_count();
"""

COUNT_CHECK = """
SELECT (SELECT count(*) FROM alerts),
       (SELECT count(*) FROM lab_alert_severity),
       (SELECT count(*) FROM alerts a JOIN lab_alert_severity s ON s.alert_id = a.id
         WHERE s.n = (SELECT count(*) FROM unnest(a.history) h WHERE h.type = 'severity'))
"""


def fixture_sql(rows):
    """Alerts with 0 to 5 history entries (some with none of type severity), equal entry times,
    empty services and two tenants."""
    return f"""
    INSERT INTO alerts(id,resource,event,environment,severity,correlate,status,service,
        "group",value,text,tags,attributes,origin,type,create_time,timeout,customer,duplicate_count,
        repeat,previous_severity,trend_indication,receive_time,last_receive_id,last_receive_time,
        update_time,history)
    SELECT id, 'node-' || i, 'Event' || (i % 17),
        CASE WHEN i % 5 = 0 THEN 'Development' ELSE 'Production' END,
        'major', '{{}}', 'open',
        CASE WHEN i % 11 = 0 THEN '{{}}'::text[]
             WHEN i % 3 = 0 THEN ARRAY['Web', 'Db' || (i % 4)]
             ELSE ARRAY['Svc' || (i % 4)] END,
        'lab', '1', 'synthetic fixture', '{{}}', '{{}}', 'desk-lab', 'exceptionAlert', t, 86400,
        CASE i % 7 WHEN 0 THEN 'other' WHEN 1 THEN 'acme' END,
        i % 13, false, 'normal', 'noChange', t, id, t + (i % 29) * interval '1 minute', t,
        COALESCE((SELECT array_agg(ROW(md5(id || j)::uuid::text, 'Event' || (i % 17),
                    CASE WHEN j % 2 = 0 THEN 'major' ELSE 'minor' END, 'open', '1', 'entry',
                    CASE WHEN (i + j) % 2 = 0 AND i % 10 <> 7 THEN 'severity' WHEN j % 4 = 1 THEN 'status' ELSE 'ack' END,
                    t + (j / 2) * interval '1 minute', NULL, NULL)::history ORDER BY j)
                    FROM generate_series(1, i % 6) AS j), '{{}}')
    FROM (SELECT i, md5('desk-' || i)::uuid::text AS id,
          timestamp '2025-01-01' + i * interval '1 second' AS t
          FROM generate_series(1, {rows}) AS i) s;"""


def alert_id(i):
    return f"md5('desk-{int(i)}')::uuid::text"


def append_sql(i, step, kind, late=False):
    """The statement shape of add_history(): the new entry first, then the history limit."""
    when = "timestamp '2024-06-01'" if late else f"timestamp '2025-06-01' + {int(step)} * interval '1 second'"
    return f"""
        UPDATE alerts
           SET history = (ARRAY[ROW(md5('append-{int(i)}-{int(step)}')::uuid::text, event, 'critical', 'open', '2',
                               'appended', '{kind}', {when}, NULL, NULL)::history] || history)[1:{HISTORY_LIMIT}],
               duplicate_count = duplicate_count + 1
         WHERE id = {alert_id(i)}"""


def duplicate_sql(i):
    """The history part of dedup_alert() when a duplicate adds no entry: an empty array is prepended."""
    return f"""
        UPDATE alerts
           SET duplicate_count = duplicate_count + 1, repeat = true,
               history = ('{{}}'::history[] || history)[1:{HISTORY_LIMIT}]
         WHERE id = {alert_id(i)}"""


def mutations(rows):
    """Named groups of single-commit statements, the same for every database of a run."""
    duplicates = [duplicate_sql(1 + (k * 41) % rows) for k in range(DUPLICATES)]
    spread = [append_sql(1 + (k * 37) % rows, k, "severity") for k in range(APPENDS)]
    # Severity and status entries alternate, so the limit removes severity entries
    # that the fixture and the first appends put into the array.
    busy = [append_sql(4, 1000 + k, "severity" if k % 2 == 0 else "status") for k in range(BUSY_APPENDS)]
    late = [append_sql(i, 5000 + i, "severity", late=True) for i in (9, 16, 23)]
    changes = [
        f"UPDATE alerts SET customer = 'other' WHERE id = {alert_id(8)}",   # acme -> other
        f"UPDATE alerts SET customer = 'acme' WHERE id = {alert_id(10)}",   # no customer -> acme
        f"UPDATE alerts SET customer = NULL WHERE id = {alert_id(14)}",     # other -> no customer
        f"UPDATE alerts SET event = 'Moved', service = ARRAY['Web', 'Web', 'Queue'] WHERE id = {alert_id(15)}",
        f"UPDATE alerts SET service = '{{}}' WHERE id = {alert_id(20)}",
        f"UPDATE alerts SET history = '{{}}' WHERE id = {alert_id(25)}",
        f"UPDATE alerts SET history = NULL WHERE id = {alert_id(26)}",
        f"DELETE FROM alerts WHERE id = {alert_id(29)}",
        f"""INSERT INTO alerts(id, resource, event, environment, severity, correlate, status, service, customer,
                duplicate_count, create_time, last_receive_time, update_time, history)
            VALUES ('lab-new-alert', 'node-new', 'Event3', 'Production', 'major', '{{}}', 'open', ARRAY['Web'], 'acme',
                7, timestamp '2025-05-01', timestamp '2025-05-02', timestamp '2025-05-02',
                ARRAY[ROW('lab-new-1', 'Event3', 'major', 'open', '1', 'new', 'severity',
                          timestamp '2025-05-01', NULL, NULL)::history,
                      ROW('lab-new-2', 'Event3', 'minor', 'open', '1', 'new', 'severity',
                          timestamp '2025-05-01', NULL, NULL)::history])""",
    ]
    return {"duplicate": duplicates, "append_spread": spread, "append_busy": busy, "append_late": late, "changes": changes}


def compiled_statements(source_root=ROOT):
    """Import the selected source in isolation and return the existing and proposed SQL."""
    result = subprocess.run(
        [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "--print-sql", str(Path(source_root).resolve())],
        check=True, capture_output=True, text=True, timeout=20,
    )
    return json.loads(result.stdout)


def _capture(source_root):
    from psycopg2.extensions import adapt
    from werkzeug.datastructures import MultiDict

    sys.path.insert(0, str(source_root))
    import alerta
    from alerta import settings
    from alerta.database.backends.postgres import Alerts, Backend
    if Path(alerta.__file__).resolve().parent != source_root / "alerta":
        raise RuntimeError("Summary trial imported another checkout or installed version of Alerta")
    if settings.HISTORY_LIMIT != HISTORY_LIMIT:
        raise RuntimeError("The source has another default history limit than the trial's appends")

    def render(statement, bindings):
        values = {}
        for key, value in bindings.items():
            adapter = Backend._adapt_datetime(value) if isinstance(value, datetime) else adapt(value)
            values[key] = adapter.getquoted().decode("ascii")
        return statement % values

    class Capture(Backend):
        def _fetchall(self, query, bindings, limit=None, offset=0):
            self.statement = render(query, bindings)
            return []

    capture = Capture()
    statements = {}
    stock = not hasattr(Backend, "_topn_group")
    for name, (params, customers) in CASES.items():
        query = Alerts.from_params(MultiDict(params), customers=customers)
        if stock:
            # Stock 9.1.0 puts the first group-by value into the SQL as it is and
            # names the result column after it. It has no "svc" group.
            group = query.group[0] if query.group else "event"
            if group not in ("event", "environment"):
                statements[name + "/flapping"] = statements[name + "/standing"] = None
                continue
            column, label = f"topn.{group}", group
        else:
            _, column = Backend._topn_group(query, "topn")
            label = "group_value"
        for kind, method, proposal in (("flapping", capture.get_topn_flapping, FLAPPING),
                                       ("standing", capture.get_topn_standing, STANDING)):
            method(query, topn=TOPN)
            statements[f"{name}/{kind}"] = {
                "existing": capture.statement,
                "read_time": render(proposal.format(
                    group=column, label=label, source=READ_TIME.format(where=query.where)), query.vars),
                "read_once": render(proposal.format(
                    group=column, label=label, source=READ_ONCE.format(where=query.where)), query.vars),
                "counted": render(proposal.format(
                    group=column, label=label, source=COUNTED.format(where=query.where)), query.vars),
            }
    unsupported = sorted(name for name, forms in statements.items() if forms is None)
    return {"stock_layout": stock, "unsupported_by_source": unsupported,
            "cases": {name: forms for name, forms in statements.items() if forms is not None}}


def sort_key(name):
    return "life_time" if name.endswith("/standing") else "count"


def compare(name, existing, proposal, existing_top, proposal_top):
    """Return facts about one case, or raise when the proposal differs from the existing result.

    Rows with equal sort keys have no defined order in either statement. The
    complete results must be equal row for row, in any order. The limited results
    must have the same sequence of sort keys, and each must be a part of the
    complete result: a row cannot be in it more times than the complete result has it.
    """
    key = sort_key(name)

    def canonical(rows):
        return sorted(json.dumps(row, sort_keys=True) for row in rows)

    if canonical(existing) != canonical(proposal):
        raise RuntimeError(f"{name}: the proposal changed the complete result")
    if not existing:
        raise RuntimeError(f"{name}: the fixture gave no group, so the case proves nothing")
    for label, rows in (("existing", existing), ("proposal", proposal)):
        keys = [row[key] for row in rows]
        if any(k is None for k in keys):
            raise RuntimeError(f"{name}: {label} returned a group without a sort key")
    if [row[key] for row in existing_top] != [row[key] for row in proposal_top]:
        raise RuntimeError(f"{name}: the proposal changed the order of the first {TOPN} sort keys")
    complete = Counter(canonical(existing))
    for label, rows in (("existing", existing_top), ("proposal", proposal_top)):
        if len(rows) != min(TOPN, len(existing)):
            raise RuntimeError(f"{name}: {label} returned an incorrect number of rows")
        if Counter(canonical(rows)) - complete:
            raise RuntimeError(f"{name}: {label} returned a limited row that the complete result lacks, "
                               "or returned it more times")
    keys = [row[key] for row in existing]
    return {
        "groups": len(existing),
        "rows_returned": len(existing_top),
        "tied_sort_keys": len(keys) - len(set(keys)),
        "first_rows_identical": existing_top == proposal_top,
        "sum_count": sum(row["count"] for row in existing),
    }


def plan_executions(plan):
    """How many times the plan ran each subplan and each scan of a history array.

    The statements of the summary trial name the expanded history "hist". A count
    that the text has one time can be several subplans in the plan.
    """
    subplans, scans = [], []

    def walk(node):
        if node.get("Parent Relationship") == "SubPlan":
            subplans.append({"name": node.get("Subplan Name"), "executions": node.get("Actual Loops")})
        if node.get("Node Type") == "Function Scan" and node.get("Alias") == "hist":
            scans.append(node.get("Actual Loops"))
        for child in node.get("Plans", ()):
            walk(child)

    walk(plan["Plan"])
    return {"subplans": subplans, "history_scans": scans}


def source_identity(root, source, ref):
    """The commit that supplies the existing SQL, apart from the commit of the harness.

    With a ref, the ref is resolved one time and the caller archives that commit. With a
    folder, the commit is the HEAD of the repository whose top is that folder (None when
    there is none), and 'modified' tells that its alerta/ folder differs from that commit.
    Reports are published, so 'given' never has a full local path: "." is the harness's
    own checkout, and any other folder is recorded by its last name only.
    """
    def git(folder, *rest):
        return subprocess.run(["git", "-C", str(folder), *rest], capture_output=True, text=True)

    if ref:
        resolved = git(root, "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}")
        if resolved.returncode:
            raise RuntimeError(f"The repository has no commit for {ref!r}")
        return {"mode": "commit", "given": ref, "commit": resolved.stdout.strip(), "modified": False}
    folder = Path(source).resolve()
    given = "." if folder == Path(root).resolve() else folder.name
    top = git(folder, "rev-parse", "--show-toplevel")
    if top.returncode or Path(top.stdout.strip()).resolve() != folder:
        return {"mode": "folder", "given": given, "commit": None, "modified": None}
    head = git(folder, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
    status = git(folder, "status", "--porcelain", "--", "alerta")
    if head.returncode or status.returncode:
        return {"mode": "folder", "given": given, "commit": None, "modified": None}
    return {"mode": "folder", "given": given, "commit": head.stdout.strip(), "modified": bool(status.stdout.strip())}


def plan_facts(plan):
    top = plan["Plan"]
    return {
        **plan_executions(plan),
        "execution_ms": plan["Execution Time"],
        "planning_ms": plan["Planning Time"],
        "shared_hit_blocks": top.get("Shared Hit Blocks"),
        "shared_read_blocks": top.get("Shared Read Blocks"),
        "temp_written_blocks": top.get("Temp Written Blocks"),
    }


def count_table_facts(output):
    """The lab table must have one row for each alert, each with the number that a recount gives."""
    alerts, counted, correct = (int(v) for v in output.split("|"))
    if not alerts == counted == correct:
        raise RuntimeError("The severity counts differ from a recount of the alerts' histories")
    return alerts


def check_cases(sql, statements):
    """Compare every form of every case. "plain" has no lab table; "counted" has it."""

    def read(db, statement):
        out = sql(db, f"SELECT to_jsonb(t) FROM ({statement}) AS t")
        return [json.loads(line) for line in out.splitlines()]

    limit = f" LIMIT {TOPN}"
    facts = {}
    for name, forms in statements.items():
        reference = read("plain", forms["existing"])
        reference_top = read("plain", forms["existing"] + limit)
        case = {}
        pairs = [("counted", "existing"), ("counted", "counted")]
        pairs += [(db, form) for form in STORAGE_FREE for db in ("plain", "counted")]
        for db, form in pairs:
            case[f"{form}_on_{db}"] = compare(
                name, reference, read(db, forms[form]), reference_top, read(db, forms[form] + limit))
        if name.startswith("tenant_"):
            listed = ",".join(f"'{r[0]}'" for row in read("counted", forms["counted"]) for r in row["resources"])
            for db in ("plain", "counted"):
                if int(sql(db, f"SELECT count(*) FROM alerts WHERE id IN ({listed}) AND customer IS DISTINCT FROM 'acme'")):
                    raise RuntimeError(f"{name}: a summary names an alert that is not the tenant's in {db}")
        facts[name] = case
    return facts


def apply_mutations(sql, rows):
    """Apply each statement to both databases in its own commit and record its WAL bytes."""
    wal = {}
    for group, statements in mutations(rows).items():
        wal[group] = {"plain": [], "counted": []}
        for number, statement in enumerate(statements):
            order = ("plain", "counted") if number % 2 == 0 else ("counted", "plain")
            for db in order:
                out = sql(db, f"""
                    SELECT pg_current_wal_insert_lsn() AS before \\gset
                    WITH changed AS ({statement} RETURNING 1) SELECT count(*) FROM changed;
                    SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'before')""").splitlines()
                if out[0] != "1":
                    raise RuntimeError(f"A change of group {group} did not change exactly one alert in {db}")
                wal[group][db].append(int(out[1]))
    return wal


def wal_summary(wal):
    return {
        group: {db: {"commits": len(values), "median_bytes": median(values), "max_bytes": max(values),
                     "total_bytes": sum(values)} for db, values in dbs.items()}
        for group, dbs in wal.items()
    }


def run_summary_trial(sql, *, rows, samples, statements):
    """Check every case, change both databases, check again, then time the forms."""
    foreign = int(sql("plain", "SELECT count(*) FROM alerts WHERE customer = 'other'"))
    if not foreign:
        raise RuntimeError("The fixture has no foreign-tenant decoy")
    count_table_facts(sql("counted", COUNT_CHECK))
    before = check_cases(sql, statements)
    wal = apply_mutations(sql, rows)
    alerts = count_table_facts(sql("counted", COUNT_CHECK))
    if alerts != rows or int(sql("plain", "SELECT count(*) FROM alerts")) != rows:
        raise RuntimeError("The changes must delete one alert and insert one alert")
    longest = sql("counted", f"SELECT cardinality(history) FROM alerts WHERE id = {alert_id(4)}")
    if int(longest) != HISTORY_LIMIT:
        raise RuntimeError("The busy alert did not reach the history limit")
    after = check_cases(sql, statements)
    for db in ("plain", "counted"):
        sql(db, "VACUUM ANALYZE")
    limit = f" LIMIT {TOPN}"
    timings = {}
    for name, forms in statements.items():
        timings[name] = {form: [] for form in FORMS}
        for sample in range(samples):
            start = sample % len(FORMS)
            for form in FORMS[start:] + FORMS[:start]:
                plan = json.loads(sql("counted", EXPLAIN + forms[form] + limit))[0]
                timings[name][form].append(plan_facts(plan))
    sizes = json.loads(sql("counted", """
        SELECT jsonb_build_object('alerts', pg_total_relation_size('alerts'),
                                  'lab_alert_severity', pg_total_relation_size('lab_alert_severity'))"""))
    return {
        "rows": rows, "topn": TOPN, "samples_per_form": samples, "foreign_tenant_rows": foreign,
        "method": "Two clones of one analyzed seed: 'plain' and 'counted' (with the lab table and its trigger). "
                  "Sequential psql calls, each in a new session. Every form is compared with the existing "
                  "statement on 'plain', before and after the same single-commit changes on both clones. "
                  "Then EXPLAIN ANALYZE samples of the limited statements rotate over the forms on "
                  "'counted', after the changes and one VACUUM ANALYZE. Times exclude connection setup, "
                  "HTTP and the conversion of rows in Python.",
        "wal_method": "WAL insert positions around each commit in one session. On this cluster only, "
                      "autovacuum and full_page_writes are off and nothing else writes, so the bytes are "
                      "the records of the commit without page images. A real server adds a page image "
                      "for the first change of each page after a checkpoint. 'duplicate' has the history "
                      "part of a duplicate that adds no entry; the trigger still runs for it.",
        "limits": "One host, one fixture shape, no concurrent writers, a trigger in place of application "
                  "code. Write latency is not measured, only WAL bytes. Rows with equal sort keys have no defined order in any form, so only the keys of "
                  "the limited result are compared in order; its rows must be a part of the complete "
                  "result, each not more times than there. Medians of a few samples are not a p95.",
        "statements": statements,
        "checked_before_changes": before,
        "checked_after_changes": after,
        "wal_bytes_per_commit": wal_summary(wal),
        "relation_bytes": sizes,
        "samples": timings,
    }


def lab(directory, args):
    pgdir = Path(
        os.environ.get("FASTPATH_PG_BINDIR")
        or subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
    )
    env = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "LANG", "LC_ALL", "LD_LIBRARY_PATH", "TZ")}
    env.update(PGHOST=str(directory), PGPORT=str(PORT))

    def cmd(name, *rest, **kw):
        binary = str(pgdir / name)
        if name in ("psql", "createdb", "dropdb") and not Path(binary).is_file():
            binary = shutil.which(name) or binary
        return subprocess.run(
            [binary, *map(str, rest)], cwd=directory, env=env, check=True, text=True,
            capture_output=True, timeout=600, **kw
        ).stdout.strip()

    def sql(db, statement):
        return cmd("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db, input=statement)

    source_root = args.source
    identity = source_identity(ROOT, args.source, args.source_commit)
    if args.source_commit:
        source_root = directory / "source"
        source_root.mkdir()
        with open(directory / "source.tar", "wb") as archive:
            subprocess.run(["git", "-C", str(ROOT), "archive", identity["commit"], "alerta"], stdout=archive, check=True)
        with tarfile.open(directory / "source.tar") as archive:
            archive.extractall(source_root, filter="data")
    compiled = compiled_statements(source_root)
    statements = compiled["cases"]
    init = ["--no-locale", "--encoding=UTF8", "--auth-local=peer", "--auth-host=reject", "-D", directory / "pg"]
    if os.environ.get("FASTPATH_PG_SHAREDIR"):
        init += ["-L", os.environ["FASTPATH_PG_SHAREDIR"]]
    cmd("initdb", *init)
    cmd("pg_ctl", "-D", directory / "pg", "-l", directory / "pg.log", "-w", "-o",
        f"-h '' -p {PORT} -k {directory} -c max_connections=8 -c shared_buffers=128MB -c autovacuum=off -c full_page_writes=off", "start")
    try:
        cmd("createdb", "seed")
        cmd("psql", "-Xq", "-v", "ON_ERROR_STOP=1", "-d", "seed", "-f", ROOT / "alerta" / "sql" / "schema.sql")
        sql("seed", fixture_sql(args.rows))
        sql("seed", "VACUUM ANALYZE alerts")
        cmd("createdb", "-T", "seed", "plain")
        cmd("createdb", "-T", "seed", "counted")
        sql("counted", COUNT_TABLE)
        sql("counted", "VACUUM ANALYZE lab_alert_severity")
        sql("plain", "CHECKPOINT")
        report = run_summary_trial(sql, rows=args.rows, samples=args.samples, statements=statements)
        report.update(
            schema=3,
            sql_source=identity,
            stock_layout=compiled["stock_layout"],
            unsupported_by_source=compiled["unsupported_by_source"],
            harness=source_identity(ROOT, ROOT, None),
            postgres=cmd("postgres", "--version"),
        )
        return report
    finally:
        cmd("pg_ctl", "-D", directory / "pg", "-m", "fast", "-w", "stop")


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "--print-sql":
        print(json.dumps(_capture(Path(sys.argv[2]).resolve())))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable-local", action="store_true", required=True)
    parser.add_argument("--rows", type=int, choices=SIZES, default=1000)
    parser.add_argument("--samples", type=int, choices=(3, 6, 9, 12), default=6)
    parser.add_argument("--source", type=Path, default=ROOT, help="Alerta source checkout that supplies the existing SQL")
    parser.add_argument("--source-commit", help="Take the existing SQL from this commit of the repository, "
                        "for example the imported stock 9.1.0 at ed6795f")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="fp-summary-") as directory:
        print(json.dumps(lab(Path(directory), args), separators=(",", ":")))


if __name__ == "__main__":
    main()
