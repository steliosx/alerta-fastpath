"""Compare the global history feed with three proposals on a disposable cluster.

The existing statement expands the history of every matching alert, sorts all
entries and then takes one page. Proposal "candidates" first takes the alerts
with the newest entries and expands only those; it needs no storage. Proposal
"candidates_indexed" is the same statement with an index on that newest entry
time. Proposal "entries" reads a lab table with one row for each entry, which a
trigger keeps current by inserting the new entries and deleting the ones that
the history limit removed. Every proposal must return the same rows in the same
order as the existing data in a total order, before and after a fixed set of
duplicates, appends, late entries, tenant transfers and deletions.
"""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess
import sys
import tarfile
import tempfile

if __package__:
    from .summary_trial import (EXPLAIN, HISTORY_LIMIT, PORT, ROOT, alert_id, duplicate_sql, mutations,
                                plan_facts, wal_summary)
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))  # Isolated mode does not add the script's folder.
    from summary_trial import (EXPLAIN, HISTORY_LIMIT, PORT, ROOT, alert_id, duplicate_sql, mutations,
                               plan_facts, wal_summary)


SIZES = (1000, 100000)
DATABASES = ("plain", "indexed", "entries")
FORMS = {"shipped": "plain", "ordered": "plain", "candidates": "plain",
         "candidates_indexed": "indexed", "entries": "entries"}
# (page size, page). 1,000 is DEFAULT_PAGE_SIZE, which the route uses when the request names none.
PAGES = ((10, 1), (100, 1), (1000, 1), (100, 3))
DEEP_DUPLICATES = 48  # One commit each, on alerts whose history is longer than the limit
SHORT_TARGETS = 16  # Alerts with 5 to 8 entries; each gets REPEATS duplicates, so later ones find room in the page
REPEATS = 4
DEEPEST = max(size * page for size, page in PAGES)
REWRITES = 3  # One commit each; the whole history is replaced, so the trigger cannot keep an entry

# name -> (request parameters, customers of the caller)
CASES = {
    "admin_all": ({}, None),
    "tenant_acme": ({}, ["acme"]),
    "tenant_rare": ({}, ["rare"]),
    "one_resource": ({"resource": "node-4"}, None),
}

ALERT_FIELDS = 'a.resource, a.environment, a.service, a."group", a.tags, a.attributes, a.origin, a.customer'
ENTRY_FIELDS = ("id", "event", "severity", "status", "value", "text", "type", "update_time", '"user"', "timeout")


def entry_fields(source):
    return ", ".join(f"{source}.{name}" for name in ENTRY_FIELDS)


# The existing rows in a total order: entry time, then alert, then position. The
# existing statement sorts by the entry time alone, so equal times have no defined order.
ORDERED = f"""
    SELECT {ALERT_FIELDS}, {entry_fields('h')}
      FROM (SELECT * FROM alerts WHERE {{where}}) a
     CROSS JOIN LATERAL unnest(a.history[1:{HISTORY_LIMIT}]) WITH ORDINALITY h
     ORDER BY h.update_time DESC, a.id, h.ordinality"""

# An entry of the first n rows belongs to one of the first n alerts in the order
# (newest entry time DESC, id): each alert before its own has an entry that sorts before it.
CANDIDATES = f"""
    SELECT {ALERT_FIELDS}, {entry_fields('h')}
      FROM (SELECT * FROM alerts WHERE {{where}}
             ORDER BY lab_history_latest(history) DESC NULLS LAST, id LIMIT {{needed}}) a
     CROSS JOIN LATERAL unnest(a.history[1:{HISTORY_LIMIT}]) WITH ORDINALITY h
     ORDER BY h.update_time DESC, a.id, h.ordinality"""

ENTRIES = f"""
    SELECT {ALERT_FIELDS}, {entry_fields('(e.item)')}
      FROM lab_history_entry e
      JOIN (SELECT * FROM alerts WHERE {{where}}) a ON a.id = e.parent
     WHERE {{tenant}}
     ORDER BY e.occurred DESC, e.parent, e.seq DESC"""

# PostgreSQL sorts NULL first in a descending order, so an alert with an entry
# that has no time must come first. A stored time of 'infinity' is not covered.
LATEST = f"""
CREATE FUNCTION lab_history_latest(history[]) RETURNS timestamp
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN bool_or(h.update_time IS NULL) THEN 'infinity'::timestamp ELSE max(h.update_time) END
      FROM unnest($1[1:{HISTORY_LIMIT}]) h $$;
"""

LATEST_INDEXES = """
CREATE INDEX lab_alerts_latest ON alerts (lab_history_latest(history) DESC NULLS LAST, id);
CREATE INDEX lab_alerts_tenant_latest ON alerts (customer, lab_history_latest(history) DESC NULLS LAST, id);
"""

# seq grows with each new entry of an alert, so "seq DESC" is the array position.
# The trigger looks for the smallest k for which the new array without its first k
# entries is the start of the old array. It inserts those k entries and deletes the
# old entries that are no longer in the array. When no old entry stays, although both
# arrays have entries, the sequence lab_history_replaced counts one replacement.
ENTRY_TABLE = f"""
CREATE TABLE lab_history_entry(
    parent text NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    seq bigint NOT NULL, tenant text, occurred timestamp, item history NOT NULL,
    PRIMARY KEY (parent, seq));
CREATE SEQUENCE lab_history_replaced;
INSERT INTO lab_history_entry
    SELECT a.id, cardinality(a.history[1:{HISTORY_LIMIT}]) - pos + 1, a.customer,
           (a.history[pos]).update_time, a.history[pos]
      FROM alerts a, LATERAL generate_subscripts(a.history, 1) pos
     WHERE pos BETWEEN 1 AND {HISTORY_LIMIT};
CREATE INDEX lab_entry_recent ON lab_history_entry (occurred DESC, parent, seq DESC);
CREATE INDEX lab_entry_tenant_recent ON lab_history_entry (tenant, occurred DESC, parent, seq DESC);
CREATE FUNCTION lab_history_entry_sync() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    o history[] := '{{}}';
    n history[] := COALESCE(NEW.history[1:{HISTORY_LIMIT}], '{{}}');
    old_len int;
    new_len int;
    k int := 0;
    top bigint;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        o := COALESCE(OLD.history[1:{HISTORY_LIMIT}], '{{}}');
        IF NEW.customer IS DISTINCT FROM OLD.customer THEN
            UPDATE lab_history_entry SET tenant = NEW.customer WHERE parent = NEW.id;
        END IF;
    END IF;
    IF n::text = o::text THEN
        RETURN NULL;
    END IF;
    old_len := cardinality(o);
    new_len := cardinality(n);
    WHILE k < new_len LOOP
        EXIT WHEN new_len - k <= old_len AND n[k + 1:new_len]::text = o[1:new_len - k]::text;
        k := k + 1;
    END LOOP;
    IF k = new_len AND new_len > 0 AND old_len > 0 THEN
        PERFORM nextval('lab_history_replaced');
    END IF;
    SELECT COALESCE(max(seq), 0) INTO top FROM lab_history_entry WHERE parent = NEW.id;
    DELETE FROM lab_history_entry WHERE parent = NEW.id AND seq <= top - (new_len - k);
    INSERT INTO lab_history_entry
        SELECT NEW.id, top + k - pos + 1, NEW.customer, (n[pos]).update_time, n[pos]
          FROM generate_series(1, k) pos;
    RETURN NULL;
END $$;
CREATE TRIGGER lab_history_entry_sync AFTER INSERT OR UPDATE OF history, customer ON alerts
    FOR EACH ROW EXECUTE FUNCTION lab_history_entry_sync();
"""

# Rows of the arrays, rows of the table, and rows that agree in alert, position, tenant, time and entry.
ENTRY_CHECK = f"""
WITH want AS (
    SELECT a.id AS parent, pos, a.customer AS tenant, (a.history[pos]).update_time AS occurred,
           a.history[pos]::text AS item
      FROM alerts a, LATERAL generate_subscripts(a.history, 1) pos WHERE pos BETWEEN 1 AND {HISTORY_LIMIT}
), have AS (
    SELECT parent, row_number() OVER (PARTITION BY parent ORDER BY seq DESC) AS pos, tenant, occurred,
           item::text AS item
      FROM lab_history_entry
)
SELECT (SELECT count(*) FROM want), (SELECT count(*) FROM have),
       (SELECT count(*) FROM want JOIN have USING (parent, pos)
         WHERE want.tenant IS NOT DISTINCT FROM have.tenant
           AND want.occurred IS NOT DISTINCT FROM have.occurred AND want.item = have.item)
"""

REPLACED = "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM lab_history_replaced"
HOT = "SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = 'alerts'"


def fixture_sql(rows):
    """Alerts with no history, an empty one, 5 to 37 entries, or 121 (more than the limit); equal
    entry times in one alert and between alerts; late entries; one entry without a time; three tenants."""
    return f"""
    INSERT INTO alerts(id,resource,event,environment,severity,correlate,status,service,
        "group",value,text,tags,attributes,origin,type,create_time,timeout,customer,duplicate_count,
        repeat,previous_severity,trend_indication,receive_time,last_receive_id,last_receive_time,
        update_time,history)
    SELECT id, 'node-' || i, 'Event' || (i % 21),
        CASE WHEN i % 3 = 0 THEN 'Development' ELSE 'Production' END,
        'major', '{{}}', 'open', ARRAY['Svc' || (i % 4)],
        'lab', '1', 'synthetic fixture', '{{}}', '{{}}', 'desk-lab', 'exceptionAlert', t, 86400,
        CASE WHEN i % 97 = 0 THEN 'rare' WHEN i % 7 = 0 THEN 'other' WHEN i % 7 = 1 THEN 'acme' END,
        i % 13, false, 'normal', 'noChange', t, id, t, t,
        CASE WHEN i % 37 = 0 THEN NULL ELSE ARRAY(
            SELECT ROW('occ-' || i || '-' || (j / 2), 'Event' || (i % 21),
                       CASE WHEN j % 3 = 0 THEN 'major' ELSE 'normal' END, 'open', j::text, 'synthetic change',
                       CASE WHEN j % 3 = 0 THEN 'status' ELSE 'severity' END,
                       CASE WHEN i = 53 AND j = 2 THEN NULL
                            ELSE timestamp '2025-01-01' + (i / 5 - j - CASE WHEN j % 7 = 0 THEN 140 ELSE 0 END)
                                 * interval '1 second' END,
                       'fixture', 3600)::history
              FROM generate_series(1, CASE WHEN i % 41 = 0 THEN 121 WHEN i % 17 = 0 THEN 0
                                           ELSE 5 + (i % 33) END) AS j ORDER BY j) END
    FROM (SELECT i, md5('desk-' || i)::uuid::text AS id,
          timestamp '2025-01-01' + i * interval '1 second' AS t
          FROM generate_series(1, {rows}) AS i) s;"""


def depth(i):
    """The number of history entries of fixture alert i; None is no array."""
    if i % 37 == 0:
        return None
    return 121 if i % 41 == 0 else 0 if i % 17 == 0 else 5 + i % 33


def changes(rows):
    """The summary trial's groups, duplicates on the longest histories, and whole replacements."""
    deep = [i for i in range(41, rows + 1, 41) if i % 37]
    groups = dict(mutations(rows))
    groups["duplicate_deep"] = [duplicate_sql(deep[k % len(deep)]) for k in range(DEEP_DUPLICATES)]
    short = [i for i in range(33, rows + 1) if depth(i) is not None and 5 <= depth(i) <= 8][:SHORT_TARGETS]
    groups["duplicate_repeat"] = [duplicate_sql(i) for _ in range(REPEATS) for i in short]
    groups["rewrite"] = [
        f"""UPDATE alerts SET history = ARRAY[ROW('rewritten-{i}', event, 'major', 'open', '3', 'rewritten',
                'severity', timestamp '2025-07-01', NULL, NULL)::history] WHERE id = {alert_id(i)}"""
        for i in (30, 31, 32)[:REWRITES]]
    return groups


def plan_sync(old, new):
    """The trigger's decision for the limited arrays: (entries to insert, old entries to keep)."""
    k = 0
    while k < len(new):
        if len(new) - k <= len(old) and new[k:] == old[:len(new) - k]:
            break
        k += 1
    return k, len(new) - k


def apply_sync(table, old, new):
    """The trigger's effect on one alert's rows, a list of (seq, entry). Returns (rows, replaced)."""
    old, new = list(old or [])[:HISTORY_LIMIT], list(new or [])[:HISTORY_LIMIT]
    if old == new:
        return table, False
    k, keep = plan_sync(old, new)
    top = max((seq for seq, _ in table), default=0)
    kept = [(seq, entry) for seq, entry in table if seq > top - keep]
    added = [(top + k - pos + 1, new[pos - 1]) for pos in range(1, k + 1)]
    return kept + added, k == len(new) and bool(new) and bool(old)


def projection(table):
    """The entries of one alert's rows in array order."""
    return [entry for _, entry in sorted(table, key=lambda row: -row[0])]


def statements_for(where, customers):
    """All forms of one case without their page. The values of 'where' are already in the text."""
    tenant = "e.tenant IN ({})".format(", ".join(f"'{c}'" for c in customers)) if customers else "TRUE"
    return {
        "ordered": ORDERED.format(where=where),
        "candidates": CANDIDATES.format(where=where, needed="{needed}"),
        "candidates_indexed": CANDIDATES.format(where=where, needed="{needed}"),
        "entries": ENTRIES.format(where=where, tenant=tenant),
    }


def paged(statement, size, page):
    offset = (page - 1) * size
    return statement.replace("{needed}", str(offset + size)) + f" LIMIT {size} OFFSET {offset}"


def compiled_statements(source_root=ROOT):
    """Import the selected source in isolation and return the existing and proposed SQL."""
    result = subprocess.run(
        [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "--print-sql", str(Path(source_root).resolve())],
        check=True, capture_output=True, text=True, timeout=20,
    )
    return json.loads(result.stdout)


def _capture(source_root):
    from flask import Flask
    from psycopg2.extensions import adapt
    from werkzeug.datastructures import MultiDict

    sys.path.insert(0, str(source_root))
    import alerta
    from alerta import settings
    from alerta.database.backends.postgres import Alerts, Backend
    if Path(alerta.__file__).resolve().parent != source_root / "alerta":
        raise RuntimeError("History trial imported another checkout or installed version of Alerta")
    if settings.HISTORY_LIMIT != HISTORY_LIMIT:
        raise RuntimeError("The source has another default history limit than the trial's statements")

    def render(statement, bindings):
        return statement % {key: adapt(value).getquoted().decode("ascii") for key, value in bindings.items()}

    class Capture(Backend):
        def _fetchall(self, query, bindings, limit=None, offset=0):
            self.statement = render(query, bindings)
            return []

    app = Flask("history-trial")
    app.config["HISTORY_LIMIT"] = settings.HISTORY_LIMIT
    capture = Capture()
    cases, predicates = {}, {}
    with app.app_context():
        for name, (params, customers) in CASES.items():
            query = Alerts.from_params(MultiDict(params), customers=customers)
            capture.get_history(query, page=1, page_size=10)
            predicates[name] = render(query.where, query.vars)
            forms = statements_for(predicates[name], customers)
            forms["shipped"] = capture.statement
            cases[name] = forms
    return {"cases": cases, "predicates": predicates}


def without_array(row):
    """The existing statement also selects the whole array; the view does not use it."""
    return {key: value for key, value in row.items() if key != "history"}


def compare_exact(name, reference, rows):
    """A proposal must return the reference page: the same rows in the same order."""
    if rows != reference:
        first = next((n for n, pair in enumerate(zip(reference, rows)) if pair[0] != pair[1]),
                     min(len(reference), len(rows)))
        raise RuntimeError(f"{name}: {len(rows)} rows against {len(reference)}; the first difference is at row {first}")
    return len(rows)


def compare_shipped(name, shipped, page, pool):
    """The existing statement has no order for equal times. Its page must have the times of the
    reference page in order, and each of its rows must be a row of the reference pool."""
    shipped = [without_array(row) for row in shipped]
    if [row["update_time"] for row in shipped] != [row["update_time"] for row in page]:
        raise RuntimeError(f"{name}: the existing statement's entry times differ from the reference page")
    left = Counter(json.dumps(row, sort_keys=True) for row in pool)
    for row in shipped:
        text = json.dumps(row, sort_keys=True)
        if not left[text]:
            raise RuntimeError(f"{name}: the existing statement returned a row that the reference does not have")
        left[text] -= 1
    return sum(a != b for a, b in zip(shipped, page))


def pool_statement(ordered, top):
    """The reference rows that can be in a page of the existing statement: the first DEEPEST rows
    and every row with the time of the last of them."""
    if len(top) < DEEPEST or top[-1]["update_time"] is None:
        return None
    return (f"SELECT * FROM ({ordered}) AS t WHERE update_time IS NULL"
            f" OR update_time >= timestamp '{top[-1]['update_time']}'")


def hot_verdicts(hot):
    """What the duplicate groups show about HOT updates with the index and with the trigger."""
    verdicts = {}
    for group, dbs in hot.items():
        if not group.startswith("duplicate"):
            continue
        plain = dbs["plain"]["hot_updates"]
        verdicts[group] = {
            db: ("not observable: 'plain' has no HOT update in this group" if plain == 0
                 else "no HOT update" if dbs[db]["hot_updates"] == 0
                 else "as many HOT updates as 'plain' or more" if dbs[db]["hot_updates"] >= plain
                 else "fewer HOT updates than 'plain'")
            for db in dbs if db != "plain"}
    return verdicts


def entry_table_facts(output):
    """The lab table must hold exactly the limited entries of the arrays, in their order."""
    wanted, stored, equal = (int(v) for v in output.split("|"))
    if not wanted == stored == equal:
        raise RuntimeError("The entry table differs from the alerts' history arrays")
    return wanted


def index_names(plan):
    """The indexes that a plan (EXPLAIN FORMAT JSON) reads."""
    found = set()

    def walk(node):
        if "Index Name" in node:
            found.add(node["Index Name"])
        for child in node.get("Plans", ()):
            walk(child)

    walk(plan["Plan"])
    return sorted(found)


def check_cases(sql, statements):
    """Compare every form of every case and page with the ordered rows of the plain database."""

    def read(db, statement):
        out = sql(db, f"SELECT to_jsonb(t) FROM ({statement}) AS t")
        return [json.loads(line) for line in out.splitlines()]

    facts = {}
    for name, forms in statements.items():
        top = read("plain", paged(forms["ordered"], DEEPEST, 1))
        wider = pool_statement(forms["ordered"], top)
        pool = read("plain", wider) if wider else top
        case = {"reference_rows_read": len(top), "reference_pool_rows": len(pool)}
        for size, page in PAGES:
            label = f"{name}/{size}x{page}"
            reference = read("plain", paged(forms["ordered"], size, page))
            offset = (page - 1) * size
            if reference != top[offset:offset + size]:
                raise RuntimeError(f"{label}: the reference page is not a part of the first {DEEPEST} reference rows")
            checked = {"rows": len(reference)}
            for db in DATABASES:
                compare_exact(f"{label}: ordered on {db}", reference, read(db, paged(forms["ordered"], size, page)))
            for form in ("candidates", "candidates_indexed", "entries"):
                compare_exact(f"{label}: {form}", reference, read(FORMS[form], paged(forms[form], size, page)))
            checked["shipped_rows_in_another_tie_order"] = compare_shipped(
                f"{label}: shipped", read("plain", forms["shipped"] + f" LIMIT {size} OFFSET {offset}"),
                reference, pool)
            case[f"{size}x{page}"] = checked
        if name.startswith("tenant_"):
            tenant = CASES[name][1][0]
            if any(row["customer"] != tenant for row in pool):
                raise RuntimeError(f"{name}: the reference has an entry of another tenant")
        facts[name] = case
    return facts


def apply_changes(sql, groups):
    """Apply each statement to every database in its own commit. Record its WAL bytes, the
    replacements that the trigger counted, and the HOT updates of each group."""
    wal, replaced, hot = {}, {}, {}

    def counters(db):
        return [int(v) for v in sql(db, HOT).split("|")]

    for group, statements in groups.items():
        wal[group] = {db: [] for db in DATABASES}
        start = {db: counters(db) for db in DATABASES}
        before = int(sql("entries", REPLACED))
        for number, statement in enumerate(statements):
            shift = number % len(DATABASES)
            for db in DATABASES[shift:] + DATABASES[:shift]:
                out = sql(db, f"""
                    SELECT pg_current_wal_insert_lsn() AS before \\gset
                    WITH changed AS ({statement} RETURNING 1) SELECT count(*) FROM changed;
                    SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'before');
                    SELECT pg_stat_force_next_flush()""").splitlines()
                if out[0] != "1":
                    raise RuntimeError(f"A change of group {group} did not change exactly one alert in {db}")
                wal[group][db].append(int(out[1]))
        replaced[group] = int(sql("entries", REPLACED)) - before
        wanted = len(statements) if group == "rewrite" else 0
        if replaced[group] != wanted:
            raise RuntimeError(f"Group {group}: the trigger replaced {replaced[group]} histories, not {wanted}")
        entry_table_facts(sql("entries", ENTRY_CHECK))
        hot[group] = {}
        for db in DATABASES:
            updates, hot_updates = (now - then for now, then in zip(counters(db), start[db]))
            hot[group][db] = {"updates": updates, "hot_updates": hot_updates}
    return wal, replaced, hot


def run_history_trial(sql, *, rows, samples, statements):
    """Check every case, change the three databases, check again, then time the forms."""
    entry_table_facts(sql("entries", ENTRY_CHECK))
    before = check_cases(sql, statements)
    wal, replaced, hot = apply_changes(sql, changes(rows))
    entries = entry_table_facts(sql("entries", ENTRY_CHECK))
    if int(sql("plain", f"SELECT cardinality(history) FROM alerts WHERE id = {alert_id(4)}")) != HISTORY_LIMIT:
        raise RuntimeError("The busy alert did not reach the history limit")
    after = check_cases(sql, statements)
    for db in DATABASES:
        sql(db, "VACUUM ANALYZE")
    order = list(FORMS)
    timings, indexes = {}, {}
    for name, forms in statements.items():
        for size, page in PAGES:
            label = f"{name}/{size}x{page}"
            timings[label] = {form: [] for form in order}
            indexes[label] = {}
            offset = (page - 1) * size
            for sample in range(samples):
                start = sample % len(order)
                for form in order[start:] + order[:start]:
                    statement = (forms[form] + f" LIMIT {size} OFFSET {offset}" if form == "shipped"
                                 else paged(forms[form], size, page))
                    plan = json.loads(sql(FORMS[form], EXPLAIN + statement))[0]
                    timings[label][form].append(plan_facts(plan))
                    indexes[label][form] = index_names(plan)
    sizes = {db: json.loads(sql(db, """
        SELECT jsonb_build_object('alerts', pg_total_relation_size('alerts'),
            'lab_history_entry', COALESCE(pg_total_relation_size(to_regclass('lab_history_entry')), 0))"""))
        for db in DATABASES}
    deep = json.loads(sql("plain", f"""
        SELECT jsonb_build_object('alerts', count(*), 'median_history_bytes',
            percentile_cont(0.5) WITHIN GROUP (ORDER BY pg_column_size(history)))
          FROM alerts WHERE cardinality(history) >= {HISTORY_LIMIT}"""))
    return {
        "rows": rows, "samples_per_form": samples, "history_entries": entries,
        "method": "Three clones of one analyzed seed: 'plain' (the function only), 'indexed' (two indexes on "
                  "the newest entry time) and 'entries' (the lab table and its trigger). Sequential psql "
                  "calls, each in a new session. Every proposal is compared row by row with the existing "
                  "data in a total order on 'plain', before and after the same single-commit changes on all "
                  "three. Then EXPLAIN ANALYZE samples rotate over the forms, after one VACUUM ANALYZE. "
                  "Times exclude connection setup, HTTP and the conversion of rows in Python.",
        "wal_method": "WAL insert positions around each commit in one session. On this cluster only, "
                      "autovacuum and full_page_writes are off and nothing else writes, so the bytes are "
                      "the records of the commit without page images. HOT updates are differences of "
                      "pg_stat_user_tables between two later sessions, for each group.",
        "limits": "One host, one fixture shape, no concurrent writers, a trigger in place of application "
                  "code. Write latency is not measured, only WAL bytes, and the trigger compares two arrays as "
                  "text on each write. The existing statement has no order "
                  "for equal entry times; only its times and the membership of its rows are compared. A "
                  "stored entry time of 'infinity' is not covered. Medians of a few samples are not a p95.",
        "statements": statements,
        "checked_before_changes": before,
        "checked_after_changes": after,
        "wal_bytes_per_commit": wal_summary(wal),
        "histories_replaced_by_trigger": replaced,
        "alerts_updates": hot,
        "hot_update_verdicts": hot_verdicts(hot),
        "relation_bytes": sizes,
        "alerts_at_history_limit": deep,
        "indexes_read": indexes,
        "median_execution_ms": {label: {form: median(s["execution_ms"] for s in values)
                                        for form, values in forms.items()} for label, forms in timings.items()},
        "samples": timings,
    }


def lab(directory, args, *, experiment=None):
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
    if args.source_commit:
        source_root = directory / "source"
        source_root.mkdir()
        with open(directory / "source.tar", "wb") as archive:
            subprocess.run(["git", "-C", str(ROOT), "archive", args.source_commit, "alerta"], stdout=archive, check=True)
        with tarfile.open(directory / "source.tar") as archive:
            archive.extractall(source_root, filter="data")
    captured = compiled_statements(source_root)
    statements = captured["cases"]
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
        sql("seed", LATEST)
        sql("seed", "VACUUM ANALYZE alerts")
        if experiment is not None:
            return experiment(cmd, sql, args, captured)
        for db in DATABASES:
            cmd("createdb", "-T", "seed", db)
        sql("indexed", LATEST_INDEXES)
        sql("entries", ENTRY_TABLE)
        for db in DATABASES:
            sql(db, "VACUUM ANALYZE")
        sql("plain", "CHECKPOINT")
        report = run_history_trial(sql, rows=args.rows, samples=args.samples, statements=statements)
        report.update(
            schema=1,
            sql_source=args.source_commit or "checkout",
            source=subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip(),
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
                        "for example the stock import")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="fp-history-") as directory:
        print(json.dumps(lab(Path(directory), args), indent=2))


if __name__ == "__main__":
    main()
