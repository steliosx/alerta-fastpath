"""Age the real alerts table through the real receive route, with four storage settings.

Idea 29 of issue #9. Codex's storage probe (docs/desk-maintenance-probe.md) crossed heap
fillfactor 100/75 with per-table autovacuum 50/0.20 and 10/0.02 on a synthetic table whose
updates changed no indexed column. This trial uses the same four settings on the alerts
table of the application schema, and ages it with POST /alert through Gunicorn.

What "aged" means here (a choice for the reviewer):
  - logical age: the fixture gives each alert of the group 'capped' a history at the
    HISTORY_LIMIT of 100 entries, and each alert of the group 'fresh' one entry;
  - physical age: rounds of POST /alert change the rows. Each round sends one request for
    each alert of one stripe (one alert in 'stripes'), with a pause between two rounds so
    that autovacuum can start. On its first, third, ... visit an alert gets a duplicate (same
    severity); on its second, fourth, ... visit a severity change.
The stripe is chosen so that one round leaves more dead rows than the threshold of the
arms with 10/0.02 and less than half the threshold of the arms with 50/0.20 (a test checks
each allowed --rows and --stripes). Codex's probe used stripes of 5%, as --stripes 20 does.

What the reading of the source predicts (alerta/models/alert.py, postgres/base.py):
  - a duplicate adds no history entry here (the status stays open and the value stays
    the same), but dedup_alert sets history=(%(history)s || history)[1:100] in each case. The
    array is a new value. When PostgreSQL keeps that array out of line (TOAST), each
    duplicate then writes the whole history to the TOAST table again. That last step is a
    prediction about PostgreSQL, not a gate: the report gives the TOAST rows written per
    request and the stored size of the history in each group;
  - a severity change (correlate_alert) adds one entry, sets the duplicate count to 0 and
    the trend, and the history stays at most 100 entries;
  - each request is one UPDATE of alerts, and each request changes last_receive_time.
    With --recent-index (the index of bench/read_index_trial.py on last_receive_time) no
    update can be a HOT update.

Each arm starts from a new database made from an empty seed (the schema and the key only).
The arm sets its storage options with ALTER TABLE, and only then inserts the fixture:
fillfactor acts only on pages written after it is set.

Gates (the verdict) use only facts that the plan fixes: each request answered 201; the
final state of each alert as the plan predicts, in each arm; the same state in all arms;
the statistics count the planned inserts and updates; the storage options are the ones set.
HOT updates, dead rows, autovacuum counts, sizes and WAL are observations. The report has
no autovacuum comparison when an arm with 10/0.02 has no autovacuum, and no latency
statement when the cluster is on tmpfs.
"""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
from http.client import HTTPException
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.parse import urlencode

try:
    from bench.housekeeping_trial import daemon, distribution, log_errors, transport
except ModuleNotFoundError:  # Started as python bench/aged_table_trial.py
    from housekeeping_trial import daemon, distribution, log_errors, transport

ROOT = Path(__file__).resolve().parents[1]
PORT = 17454  # Unix socket in a new private directory for each invocation
LOGIN = "bench@example.invalid"
HISTORY_LIMIT = 100  # The product default (alerta/settings.py); the trial does not change it
GROUPS = {"fresh": 1, "capped": HISTORY_LIMIT}  # History entries of each alert in the fixture
EVENT = "AgeEvent"
VALUE = "1"  # The value of each fixture entry and each request: no value-change entry
TIMEOUT = 86400
ARMS = {  # heap fillfactor, autovacuum_vacuum_threshold, autovacuum_vacuum_scale_factor
    "ff100_av50": (100, 50, 0.20),
    "ff100_av10": (100, 10, 0.02),
    "ff75_av50": (75, 50, 0.20),
    "ff75_av10": (75, 10, 0.02),
}
TIGHT = ("ff100_av10", "ff75_av10")
LOOSE = ("ff100_av50", "ff75_av50")
ROWS = (500, 1000, 4000)
STRIPES = (10, 20)
NAPTIME_SECONDS = 1
STATS_WAIT_SECONDS = 15
DESK_READS = 20
DESK_PATH = "/alerts?page=1&page-size=50"
RECENT_INDEX = "CREATE INDEX trial_recent ON alerts (last_receive_time DESC) INCLUDE (severity, status)"
LESS = {"major": "minor", "minor": "major"}
TREND = {"minor": "lessSevere", "major": "moreSevere"}  # Trend after a change to this severity

LIMITS = [
    "The rounds compress the churn of a shift into minutes; this is not an eight-hour soak.",
    "No long open transaction holds back cleanup; a real desk or backup can.",
    "One client process sends the requests. The default plugins run; remote_ip adds 'ip' to the attributes "
    "in the same UPDATE. No housekeeping and no desk writes run.",
    "Arms run one after another on one cluster; --reverse runs them in the other order.",
    "Statistics are PostgreSQL estimates, except the insert and update counts that are gates.",
    "Latency is an observation only, and only when the cluster is not on tmpfs.",
]


def resource(group, i):
    return f"age-{group}-{i}"


def plan(rows, rounds, stripes):
    """One list for each round: (group, i, kind) for each alert of the stripe of that round.
    Round r is visit r // stripes of its alerts: an even visit is a duplicate, an odd one a
    severity change."""
    out = []
    for r in range(rounds):
        kind = "severity" if (r // stripes) % 2 else "duplicate"
        out.append([(group, i, kind) for group in GROUPS for i in range(1, rows + 1) if i % stripes == r % stripes])
    return out


def seed_state(rows):
    return {
        resource(group, i): {
            "severity": "major", "status": "open", "duplicate_count": 0, "repeat": False,
            "previous_severity": "normal", "trend_indication": "noChange", "history_len": entries,
            "newest_type": "new" if entries == 1 else "status",
        }
        for group, entries in GROUPS.items() for i in range(1, rows + 1)
    }


def apply(state, kind):
    """The change that one request makes, as the source reads."""
    after = dict(state)
    if kind == "duplicate":
        after.update(duplicate_count=state["duplicate_count"] + 1, repeat=True)
    else:
        severity = LESS[state["severity"]]
        after.update(severity=severity, previous_severity=state["severity"], trend_indication=TREND[severity],
                     duplicate_count=0, repeat=False, history_len=min(HISTORY_LIMIT, state["history_len"] + 1),
                     newest_type="severity")
    return after


def predicted(rows, rounds, stripes):
    state = seed_state(rows)
    for round_ in plan(rows, rounds, stripes):
        for group, i, kind in round_:
            key = resource(group, i)
            state[key] = apply(state[key], kind)
    return state


def fixture_sql(rows):
    """One INSERT for each group. Entry 1 is the newest: Alerta puts a new entry first.
    Each entry has its own id, as each receipt has its own id in the application
    (History(id=self.id) in alert.py). An array of 100 entries with one repeated id would
    compress far more than real history and could stay inline."""
    ago = "(NOW() at time zone 'utc') - interval '1 second' * "
    parts = []
    for group, entries in GROUPS.items():
        parts.append(f"""
    INSERT INTO alerts(id,resource,event,environment,severity,correlate,status,service,
        "group",value,text,tags,attributes,origin,type,create_time,timeout,customer,duplicate_count,
        repeat,previous_severity,trend_indication,receive_time,last_receive_id,last_receive_time,
        update_time,history)
    SELECT id, 'age-{group}-' || i, '{EVENT}', 'Production', 'major', '{{}}', 'open',
        ARRAY['Lab'], 'lab', '{VALUE}', 'synthetic fixture', '{{}}', '{{}}', 'age-{group}', 'exceptionAlert',
        {ago}{2 * TIMEOUT}, {TIMEOUT}, NULL, 0, false, 'normal', 'noChange',
        {ago}{2 * TIMEOUT}, id, {ago}3600, {ago}3600,
        ARRAY(SELECT ROW(md5(id || '-' || k)::uuid::text, '{EVENT}', 'major', 'open', '{VALUE}', 'synthetic seed ' || k,
                         CASE WHEN k = {entries - 1} THEN 'new' ELSE 'status' END,
                         {ago}(3600 + 60 * k), 'seed', {TIMEOUT})::history
              FROM generate_series(0, {entries - 1}) AS k ORDER BY k)
    FROM (SELECT i, md5('age-{group}-' || i)::uuid::text AS id FROM generate_series(1, {int(rows)}) AS i) s;""")
    return "\n".join(parts)


def storage_sql(arm, recent_index):
    fill, threshold, scale = ARMS[arm]
    options = (f"fillfactor = {fill}, autovacuum_vacuum_threshold = {threshold}, "
               f"autovacuum_vacuum_scale_factor = {scale}, toast.autovacuum_vacuum_threshold = {threshold}, "
               f"toast.autovacuum_vacuum_scale_factor = {scale}")
    return f"ALTER TABLE alerts SET ({options});" + (f"\n{RECENT_INDEX};" if recent_index else "")


def expected_options(arm):
    fill, threshold, scale = ARMS[arm]
    return ({f"fillfactor={fill}", f"autovacuum_vacuum_threshold={threshold}",
             f"autovacuum_vacuum_scale_factor={scale}"},
            {f"autovacuum_vacuum_threshold={threshold}", f"autovacuum_vacuum_scale_factor={scale}"})


TOAST = "(SELECT reltoastrelid FROM pg_class WHERE oid = 'alerts'::regclass)"
HEAP_STATS = ("n_tup_ins, n_tup_upd, n_tup_hot_upd, n_tup_del, n_live_tup, n_dead_tup, vacuum_count, "
              "autovacuum_count, autoanalyze_count")
STATS = f"""SELECT json_build_object(
  'heap', (SELECT row_to_json(s) FROM (SELECT {HEAP_STATS} FROM pg_stat_user_tables
                                        WHERE relid = 'alerts'::regclass) s),
  'toast', (SELECT row_to_json(s) FROM (SELECT n_tup_ins, n_tup_del, n_live_tup, n_dead_tup, vacuum_count,
                                               autovacuum_count FROM pg_stat_all_tables WHERE relid = {TOAST}) s),
  'options', (SELECT reloptions FROM pg_class WHERE oid = 'alerts'::regclass),
  'toast_options', (SELECT reloptions FROM pg_class WHERE oid = {TOAST}))"""
SIZES = f"""SELECT json_build_object('heap_bytes', pg_relation_size('alerts'),
  'toast_bytes', pg_relation_size({TOAST}), 'index_bytes', pg_indexes_size('alerts'))"""
HISTORY_BYTES = """SELECT json_object_agg(origin, json_build_object('avg', avg_bytes, 'max', max_bytes)) FROM (
  SELECT origin, round(avg(pg_column_size(history)))::int AS avg_bytes, max(pg_column_size(history)) AS max_bytes
    FROM alerts GROUP BY origin) s"""
OUT_OF_LINE = """SELECT json_object_agg(origin, n) FROM (
  SELECT origin, count(*) FILTER (WHERE pg_column_toast_chunk_id(history) IS NOT NULL) AS n
    FROM alerts GROUP BY origin) s"""
OUT_OF_LINE_FROM = 170000  # pg_column_toast_chunk_id() is in PostgreSQL 17 and later
STATE = """SELECT COALESCE(json_agg(row_to_json(s) ORDER BY resource), '[]') FROM (
  SELECT resource, severity, status, duplicate_count, repeat, previous_severity, trend_indication,
         cardinality(history) AS history_len, (history[1]).type AS newest_type FROM alerts) s"""
WAL = "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')"


def payload(group, i, severity):
    return {"resource": resource(group, i), "event": EVENT, "environment": "Production", "severity": severity,
            "service": ["Lab"], "group": "lab", "value": VALUE, "text": "lab churn", "origin": f"age-{group}",
            "type": "exceptionAlert", "timeout": TIMEOUT}


def churn(http, rounds, severities, clients, pause, sleep, clock=time.monotonic):
    """Send each round; the requests of one round go to 'clients' threads. Each alert has one
    request in a round, so the order of the requests of one alert is the order of the rounds."""
    answers, millis = Counter(), []

    def send(item):
        group, i, kind = item
        key = resource(group, i)
        severity = LESS[severities[key]] if kind == "severity" else severities[key]
        started = clock()
        try:
            status, _ = http("/alert", "POST", payload(group, i, severity))
        except (OSError, HTTPException):
            status = "no answer"
        return key, severity, status, (clock() - started) * 1000

    with ThreadPoolExecutor(clients) as pool:
        for number, round_ in enumerate(rounds):
            for key, severity, status, ms in pool.map(send, round_):
                answers[str(status)] += 1
                millis.append(ms)
                if status == 201:
                    severities[key] = severity
            if number + 1 < len(rounds):
                sleep(pause)
    return answers, millis


def desk_reads(http, count=DESK_READS, clock=time.monotonic):
    answers, millis = Counter(), []
    for _ in range(count):
        started = clock()
        try:
            status, _ = http(DESK_PATH)
        except (OSError, HTTPException):
            status = "no answer"
        answers[str(status)] += 1
        millis.append((clock() - started) * 1000)
    return answers, millis


def state_problems(expect, rows):
    """Each alert whose final row differs from the plan, with the fields that differ."""
    found = {row["resource"]: row for row in rows}
    problems = []
    for key, want in expect.items():
        row = found.get(key)
        if row is None:
            problems.append({"resource": key, "missing": True})
            continue
        fields = {f: {"want": v, "got": row.get(f)} for f, v in want.items() if row.get(f) != v}
        if fields:
            problems.append({"resource": key, "fields": fields})
    problems += [{"resource": key, "unexpected": True} for key in sorted(set(found) - set(expect))]
    return problems


def dead_rows_per_round(rows, stripes):
    return rows * len(GROUPS) // stripes


def threshold(arm, rows):
    _, base, scale = ARMS[arm]
    return base + scale * rows * len(GROUPS)


def wait_for_stats(sql, db, counter, value, sleep, seconds=STATS_WAIT_SECONDS):
    """Backends send their counters when they end. Read until the counter has the value."""
    deadline = seconds
    while True:
        stats = json.loads(sql(db, STATS))
        if (stats.get("heap") or {}).get(counter) == value or deadline <= 0:
            return stats
        sleep(0.5)
        deadline -= 0.5


def options_as_set(arm, stats):
    heap, toast = expected_options(arm)
    return set(stats.get("options") or ()) == heap and set(stats.get("toast_options") or ()) == toast


def difference(after, before):
    """The change of each counter during the churn and the desk reads."""
    return {part: {k: v - ((before.get(part) or {}).get(k) or 0) for k, v in (after.get(part) or {}).items()
                   if isinstance(v, (int, float))} for part in ("heap", "toast")}


def hot_share(heap):
    updates = heap.get("n_tup_upd") or 0
    return round(heap.get("n_tup_hot_upd", 0) / updates, 4) if updates else None


def run_arm(sql, clone, drop, serve, arm, *, rows, rounds, stripes, clients, pause, recent_index, sleep):
    db = f"arm_{arm}"
    work = plan(rows, rounds, stripes)
    updates = sum(len(r) for r in work)
    clone(db)
    try:
        sql(db, storage_sql(arm, recent_index))
        sql(db, fixture_sql(rows))
        sql(db, "VACUUM ANALYZE alerts")
        stats_before = wait_for_stats(sql, db, "n_tup_ins", rows * len(GROUPS), sleep)
        before = json.loads(sql(db, SIZES))
        wal_before = float(sql(db, WAL))
        severities = {key: s["severity"] for key, s in seed_state(rows).items()}
        with serve(db) as http:
            answers, post_ms = churn(http, work, severities, clients, pause, sleep)
            wal_after = float(sql(db, WAL))
            aged_answers, aged_ms = desk_reads(http)
        stats = wait_for_stats(sql, db, "n_tup_upd", updates, sleep)
        aged = json.loads(sql(db, SIZES))
        history = json.loads(sql(db, HISTORY_BYTES))
        out_of_line = (json.loads(sql(db, OUT_OF_LINE))
                       if int(sql(db, "SHOW server_version_num")) >= OUT_OF_LINE_FROM else "not available")
        state = json.loads(sql(db, STATE))
        sql(db, "VACUUM (ANALYZE) alerts")
        vacuumed = json.loads(sql(db, SIZES))
        sql(db, "VACUUM FULL alerts")
        compact = json.loads(sql(db, SIZES))
        with serve(db) as http:
            compact_answers, compact_ms = desk_reads(http)
    finally:
        drop(db)
    heap = stats.get("heap") or {}
    churned = difference(stats, stats_before)
    problems = state_problems(predicted(rows, rounds, stripes), state)
    return {
        "storage": dict(zip(("fillfactor", "autovacuum_vacuum_threshold", "autovacuum_vacuum_scale_factor"),
                            ARMS[arm])),
        "requests": dict(answers),
        "planned_updates": updates,
        "checks": {
            "each_request_201": set(answers) == {"201"} and sum(answers.values()) == updates,
            "state_as_planned": not problems,
            "stats_counted": heap.get("n_tup_upd") == updates and heap.get("n_tup_ins") == rows * len(GROUPS),
            "options_as_set": options_as_set(arm, stats),
            "desk_reads_200": set(aged_answers) == {"200"} and set(compact_answers) == {"200"},
        },
        "state_problems": problems[:20],
        "state_problem_count": len(problems),
        "state_signature": sha256(json.dumps(state, sort_keys=True).encode()).hexdigest(),
        "stats": stats,
        "stats_during_churn": churned,
        "toast_rows_written_per_request": round(churned["toast"].get("n_tup_ins", 0) / updates, 3) if updates else None,
        "hot_share": hot_share(heap),
        "history_bytes": history,
        "history_out_of_line_rows": out_of_line,
        "sizes": {"before": before, "aged": aged, "after_vacuum": vacuumed, "after_vacuum_full": compact},
        "wal_bytes_churn": wal_after - wal_before,
        "post_ms": distribution(post_ms),
        "desk_ms": {"aged": distribution(aged_ms), "after_vacuum_full": distribution(compact_ms),
                    "answers_aged": dict(aged_answers), "answers_after_vacuum_full": dict(compact_answers)},
    }


def run_aged_trial(sql, clone, drop, serve, *, rows, rounds, stripes, clients, pause, recent_index, reverse,
                   latency_statement, sleep=time.sleep):
    order = list(ARMS)[::-1] if reverse else list(ARMS)
    arms = {arm: run_arm(sql, clone, drop, serve, arm, rows=rows, rounds=rounds, stripes=stripes, clients=clients,
                         pause=pause, recent_index=recent_index, sleep=sleep) for arm in order}
    verdict = {
        "each_request_201": all(a["checks"]["each_request_201"] for a in arms.values()),
        "state_as_planned": all(a["checks"]["state_as_planned"] for a in arms.values()),
        "arms_same_state": len({a["state_signature"] for a in arms.values()}) == 1,
        "stats_counted": all(a["checks"]["stats_counted"] for a in arms.values()),
        "options_as_set": all(a["checks"]["options_as_set"] for a in arms.values()),
        "desk_reads_200": all(a["checks"]["desk_reads_200"] for a in arms.values()),
    }
    if recent_index:
        verdict["no_hot_update_with_recent_index"] = all(
            (a["stats"].get("heap") or {}).get("n_tup_hot_upd") == 0 for a in arms.values())
    autovacuums = {arm: ((arms[arm]["stats"].get("heap") or {}).get("autovacuum_count"),
                         (arms[arm]["stats"].get("toast") or {}).get("autovacuum_count")) for arm in arms}
    comparable = all(verdict.values()) and all((autovacuums[arm][0] or 0) > 0 for arm in TIGHT)
    kinds = Counter(kind for r in plan(rows, rounds, stripes) for _, _, kind in r)
    return {
        "trial": "aged_table",
        "plan": {"rows_per_group": rows, "history_entries": GROUPS, "rounds": rounds, "stripes": stripes,
                 "requests_per_arm": sum(kinds.values()), "kinds": dict(kinds), "pause_seconds": pause,
                 "clients": clients, "recent_index": recent_index, "arm_order": order},
        "verdict": verdict,
        "arms": arms,
        "observations": {
            "hot_share": {arm: a["hot_share"] for arm, a in arms.items()},
            "autovacuum_count_heap_toast": autovacuums,
            "autovacuum_comparison": "made" if comparable else
            "no verdict: a gate is false or an arm with 10/0.02 had no autovacuum of the heap",
            "latency_statement": latency_statement and all(verdict.values()),
        },
        "limits": LIMITS,
    }


LAB_APP = """import os
from pathlib import Path
import alerta
from alerta.fastpath import create_app as factory

def create_app():
    if Path(alerta.__file__).resolve().parent != Path(os.environ['LAB_CHECKOUT']) / 'alerta':
        raise RuntimeError('Wrong application source')
    return factory()
"""


def lab(directory, args):
    pgdir = Path(
        os.environ.get("FASTPATH_PG_BINDIR")
        or subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
    )
    env = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "LANG", "LC_ALL", "LD_LIBRARY_PATH", "TZ")}
    checkout = directory / "source"
    env.update(PGHOST=str(directory), PGPORT=str(PORT), SECRET_KEY=secrets.token_hex(32),
               ALERTA_SVR_CONF_FILE=str(directory / "conf.py"), PYTHONNOUSERSITE="1",
               PYTHONPATH=os.pathsep.join((str(checkout), str(directory))), LAB_CHECKOUT=str(checkout),
               PYTHONDONTWRITEBYTECODE="1")

    def url(db):
        return f"postgresql:///{db}?" + urlencode({"host": str(directory), "port": PORT})

    def binary(name):
        path = str(pgdir / name)
        if name in ("psql", "createdb", "dropdb") and not Path(path).is_file():
            path = shutil.which(name) or path
        return path

    def cmd(name, *rest, **kw):
        return subprocess.run([binary(name), *map(str, rest)], cwd=directory, env=env, check=True, text=True,
                              capture_output=True, timeout=900, **kw).stdout.strip()

    def sql(db, statement):
        return cmd("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db, input=statement)

    def clone(name):
        cmd("createdb", "-T", "seed", name)

    def drop(name):
        cmd("dropdb", "--if-exists", name)

    commit = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()
    modified = bool(subprocess.check_output(
        ["git", "-C", str(ROOT), "status", "--porcelain", "--", "alerta", "bench/aged_table_trial.py",
         "bench/housekeeping_trial.py"], text=True).strip())
    checkout.mkdir()
    with open(directory / "source.tar", "wb") as archive:
        subprocess.run(["git", "-C", str(ROOT), "archive", commit, "alerta"], stdout=archive, check=True)
    with tarfile.open(directory / "source.tar") as archive:
        archive.extractall(checkout, filter="data")
    (directory / "lab_app.py").write_text(LAB_APP)
    (directory / "conf.py").write_text(
        "AUTH_REQUIRED = True\nALLOW_READONLY = False\nSIGNUP_ENABLED = False\nDEBUG = False\n"
        f"ADMIN_USERS = {[LOGIN]!r}\nALLOWED_ENVIRONMENTS = ['Production', 'Development']\n"
        f"ALERT_TIMEOUT = {TIMEOUT}\n")
    key = []
    gunicorn = str(Path(sys.executable).parent / "gunicorn")

    @contextmanager
    def serve(db):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(16)
            port = listener.getsockname()[1]
            log = directory / f"gunicorn_{db}.log"
            started = [gunicorn, "--workers", args.workers, "--threads", 1, "--timeout", 120,
                       "--bind", f"fd://{listener.fileno()}", "lab_app:create_app()"]
            with daemon(list(map(str, started)), dict(env, DATABASE_URL=url(db)), directory, log,
                        (listener.fileno(),)) as proc:
                http = transport(port, key[0], 60)
                for _ in range(100):
                    if proc.poll() is not None:
                        raise RuntimeError(f"Gunicorn exited before it was ready {log_errors(log)}")
                    try:
                        if http("/management/gtg")[0] == 200:
                            break
                    except (OSError, HTTPException):
                        pass
                    time.sleep(0.1)
                else:
                    raise RuntimeError(f"Gunicorn did not become ready {log_errors(log)}")
                yield http

    init = ["--no-locale", "--encoding=UTF8", "--auth-local=peer", "--auth-host=reject", "-D", directory / "pg"]
    if os.environ.get("FASTPATH_PG_SHAREDIR"):
        init += ["-L", os.environ["FASTPATH_PG_SHAREDIR"]]
    cmd("initdb", *init)
    cmd("pg_ctl", "-D", directory / "pg", "-l", directory / "pg.log", "-w", "-o",
        f"-h '' -p {PORT} -k {directory} -c max_connections=32 -c shared_buffers=128MB -c autovacuum=on "
        f"-c autovacuum_naptime={NAPTIME_SECONDS}", "start")
    try:
        cmd("createdb", "seed")
        made = [str(Path(sys.executable).parent / "alertad"), "key", "--username", LOGIN, "--duration", "7200",
                "--scope", "admin:management", "--scope", "read:alerts", "--scope", "write:alerts"]
        value = subprocess.run(made, cwd=directory, env=dict(env, DATABASE_URL=url("seed")), check=True, text=True,
                               capture_output=True, timeout=90).stdout.strip()
        if len(value) != 40:
            raise RuntimeError("Expected one disposable key")
        key.append(value)
        if sql("seed", "SELECT count(*) FROM alerts") != "0":
            raise RuntimeError("The seed must have an empty alerts table")
        filesystem = subprocess.run(["stat", "-f", "-c", "%T", str(directory / "pg")],
                                    capture_output=True, text=True).stdout.strip() or None
        report = run_aged_trial(sql, clone, drop, serve, rows=args.rows, rounds=args.rounds, stripes=args.stripes,
                                clients=args.clients, pause=args.pause_seconds, recent_index=args.recent_index,
                                reverse=args.reverse, latency_statement=filesystem not in (None, "tmpfs"))
        report.update(
            schema=1,
            source={"commit": commit, "modified": modified},
            settings={"HISTORY_LIMIT": "product default", "ALERT_TIMEOUT": TIMEOUT, "PLUGINS": "product default",
                      "autovacuum_naptime_seconds": NAPTIME_SECONDS},
            gunicorn={"workers": args.workers, "threads": 1, "worker_class": "sync"},
            postgres=cmd("postgres", "--version"),
            cluster_filesystem=filesystem,
        )
        return report
    finally:
        cmd("pg_ctl", "-D", directory / "pg", "-m", "fast", "-w", "stop")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--disposable-local", action="store_true", required=True)
    parser.add_argument("--rows", type=int, choices=ROWS, default=1000, help="Alerts in each group")
    parser.add_argument("--rounds", type=int, choices=(20, 40, 60), default=40,
                        help="With 40 rounds and 20 stripes each alert has a duplicate, then a severity change")
    parser.add_argument("--stripes", type=int, choices=STRIPES, default=20,
                        help="A round sends one request for one alert in this number")
    parser.add_argument("--pause-seconds", type=float, choices=(0, 2, 5), default=2,
                        help="Pause between two rounds; autovacuum_naptime is 1 second")
    parser.add_argument("--clients", type=int, choices=(1, 2, 4), default=2)
    parser.add_argument("--workers", type=int, choices=(1, 2, 4), default=2)
    parser.add_argument("--recent-index", action="store_true",
                        help="Add the index on last_receive_time in each arm; no update can then be HOT")
    parser.add_argument("--reverse", action="store_true", help="Run the arms in the other order")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="fp-aged-") as directory:
        report = lab(Path(directory), args)
    print(json.dumps(report, separators=(",", ":")))
    if not all(report["verdict"].values()):
        sys.exit("A gate is false; the report has each arm.")


if __name__ == "__main__":
    main()
