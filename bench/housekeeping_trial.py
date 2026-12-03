"""Compare the real housekeeping route with bounded steps of the same functions.

GET /management/housekeeping deletes old alerts with two statements that have no limit,
reads three complete lists (to expire, to unshelve, to un-acknowledge) and then changes
each alert in one request. The lab route in bench/housekeeping_driver.py does one phase for
a limited number of alerts in each request, with the same application functions.

Two arms start from new clones of one seed: "route" (the real route) and "driver" (the lab
route, called until each phase has no more work). Each arm runs two passes. The report has

  - for each group of the fixture, the outcome that the reading of the source predicts,
    and each alert of each arm and pass that has another outcome;
  - the complete list of differences between the arms, by alert and field, in which only
    the times that the run itself wrote are masked;
  - for each pass: the number of requests, the time of each request and the WAL bytes.

Three groups have no predicted outcome ("recorded"): an alert with two ACK entries, an
acknowledged alert that is due for expiry and for the ACK timeout in one pass, and an
acknowledged alert whose newest entry is a later entry with status ack. Their rows are in
the report as the run left them.

This first part has no desk load and no plugin that rejects. It decides if the fixture and
the two arms behave as read, before a latency comparison is built on them.
"""

import argparse
from contextlib import contextmanager
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.parse import urlencode

ROOT = Path(__file__).resolve().parents[1]
PORT = 17453  # Unix socket in a new private directory for each invocation
LOGIN = "bench@example.invalid"
ARMS = ("route", "driver")
PASSES = 2
PHASES = ("delete_old", "delete_info", "expire", "unshelve", "unack")
MAX_STEPS = 10000
HOUR = 3600
DAY = 86400

# The trial sets each value that decides which alert is due. Each due alert is due by one
# hour or more, and each alert that must stay is one hour or more from its limit, so that the
# time that the run takes does not change a group.
SETTINGS = {
    "ALERT_TIMEOUT": DAY,
    "ACK_TIMEOUT": 2 * HOUR,
    "SHELVE_TIMEOUT": 2 * HOUR,
    "DELETE_EXPIRED_AFTER": DAY,
    "DELETE_INFO_AFTER": 12 * HOUR,
}

GONE = "gone"
SAME = ("seed", ())  # The seed status and no new history entry


def entry(status, kind, age, timeout=DAY, severity="major"):
    return {"status": status, "type": kind, "age": age, "timeout": timeout, "severity": severity}


def group(status, last_receive_age, timeout, history, expect, *, severity="major", update_age=None):
    """One group of the fixture. 'history' has the newest entry first, as the application stores it.

    'expect' is None (recorded only) or the outcome after pass 1 and after pass 2: GONE, or
    the status and the types of the entries that are new since the seed, newest first.
    """
    return {"status": status, "severity": severity, "last_receive_age": last_receive_age, "timeout": timeout,
            "update_age": history[0]["age"] if update_age is None else update_age, "history": history,
            "expect": expect}


NEW = entry("open", "new", 6 * DAY)
GROUPS = {
    # Deleted by the first statement. The deletes run before the lists are read.
    "delete_old": group("closed", 3 * DAY, DAY, [entry("closed", "close", 3 * DAY), NEW], (GONE, GONE)),
    "delete_info": group("open", 2 * DAY, 0, [entry("open", "new", 2 * DAY, severity="informational")],
                         (GONE, GONE), severity="informational"),
    # Expired in pass 1. Younger than DELETE_EXPIRED_AFTER, so pass 2 does not delete it.
    "expire": group("open", 3 * HOUR, HOUR, [entry("open", "new", 3 * HOUR)],
                    (("expired", ("expired",)), ("expired", ("expired",)))),
    # Expired in pass 1 and older than DELETE_EXPIRED_AFTER, so pass 2 deletes it.
    "expire_then_delete": group("open", 3 * DAY, HOUR, [entry("open", "new", 3 * DAY)],
                                (("expired", ("expired",)), GONE)),
    "unack": group("ack", HOUR, DAY, [entry("ack", "ack", 4 * HOUR, HOUR), entry("open", "new", 5 * HOUR)],
                   (("open", ("timeout",)), ("open", ("timeout",)))),
    "unshelve": group("shelved", HOUR, DAY,
                      [entry("shelved", "shelve", 4 * HOUR, HOUR), entry("open", "new", 5 * HOUR)],
                      (("open", ("timeout",)), ("open", ("timeout",)))),
    # Alerts that must stay as they are.
    "stay_timeout_zero": group("open", 2 * DAY, 0, [entry("open", "new", 2 * DAY, 0)], (SAME, SAME)),
    "stay_timeout_null": group("open", 2 * DAY, None, [entry("open", "new", 2 * DAY, None)], (SAME, SAME)),
    "stay_not_due": group("open", HOUR, DAY, [entry("open", "new", HOUR)], (SAME, SAME)),
    "stay_ack_not_due": group("ack", HOUR, DAY, [entry("ack", "ack", HOUR, DAY), entry("open", "new", 2 * HOUR)],
                              (SAME, SAME)),
    "stay_ack_entry_null": group("ack", HOUR, DAY,
                                 [entry("ack", "ack", 4 * HOUR, None), entry("open", "new", 5 * HOUR)],
                                 (SAME, SAME)),
    "stay_ack_entry_zero": group("ack", HOUR, DAY,
                                 [entry("ack", "ack", 4 * HOUR, 0), entry("open", "new", 5 * HOUR)],
                                 (SAME, SAME)),
    # Recorded, not predicted.
    "closed_due": group("closed", 3 * HOUR, HOUR, [entry("closed", "close", 3 * HOUR), entry("open", "new", 4 * HOUR)],
                        None),
    "two_ack_entries": group("ack", HOUR, DAY,
                             [entry("ack", "ack", 2 * HOUR, DAY), entry("open", "timeout", 3 * HOUR),
                              entry("ack", "ack", 5 * HOUR, HOUR), entry("open", "new", 6 * HOUR)], None),
    "due_twice": group("ack", 3 * HOUR, HOUR,
                       [entry("ack", "ack", 150 * 60, HOUR), entry("open", "new", 3 * HOUR, HOUR)], None),
    "renewed_ack": group("ack", HOUR, DAY,
                         [entry("ack", "severity", 4 * HOUR, DAY, severity="critical"),
                          entry("ack", "ack", 5 * HOUR, HOUR), entry("open", "new", 6 * HOUR)],
                         None, severity="critical"),
}


def number(value):
    return "NULL" if value is None else str(int(value))


def fixture_sql(rows):
    """One INSERT for each group, with 'rows' alerts and all times as an age before now (UTC).

    Each alert has its own resource: the application reads the history of an alert by
    environment, resource and event, in the order of the entry times.
    """
    statements = []
    for name, spec in GROUPS.items():
        ago = "(NOW() at time zone 'utc') - interval '1 second' * "
        history = ", ".join(
            f"ROW(id, 'HkEvent', '{e['severity']}', '{e['status']}', '1', 'synthetic seed', '{e['type']}', "
            f"{ago}{int(e['age'])}, 'seed', {number(e['timeout'])})::history" for e in spec["history"])
        created = max(e["age"] for e in spec["history"])
        statements.append(f"""
    INSERT INTO alerts(id,resource,event,environment,severity,correlate,status,service,
        "group",value,text,tags,attributes,origin,type,create_time,timeout,customer,duplicate_count,
        repeat,previous_severity,trend_indication,receive_time,last_receive_id,last_receive_time,
        update_time,history)
    SELECT id, 'hk-{name}-' || i, 'HkEvent', 'Production', '{spec['severity']}', '{{}}', '{spec['status']}',
        ARRAY['Lab'], 'lab', '1', 'synthetic fixture', '{{}}', '{{}}', 'hk-{name}', 'exceptionAlert',
        {ago}{int(created)}, {number(spec['timeout'])},
        CASE WHEN i % 2 = 0 THEN 'east' ELSE 'west' END, 0, false, 'normal', 'noChange',
        {ago}{int(created)}, id, {ago}{int(spec['last_receive_age'])}, {ago}{int(spec['update_age'])},
        ARRAY[{history}]
    FROM (SELECT i, md5('hk-{name}-' || i)::uuid::text AS id FROM generate_series(1, {int(rows)}) AS i) s;""")
    return "\n".join(statements)


SNAPSHOT = "SELECT row_to_json(a) FROM alerts a ORDER BY id"
WAL = "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')"


def snapshot(sql, db):
    return {row["id"]: row for row in map(json.loads, sql(db, SNAPSHOT).splitlines())}


def group_of(row):
    return row["origin"][len("hk-"):]


def new_entries(row, seed):
    return row["history"][:max(len(row["history"]) - len(seed["history"]), 0)]


def check_row(seed, row, expect):
    """The problems of one alert against the predicted outcome. An empty list is a pass."""
    if expect == GONE:
        return [] if row is None else ["the alert is not deleted"]
    if row is None:
        return ["the alert is deleted"]
    status, kinds = expect
    status = seed["status"] if status == "seed" else status
    problems = []
    added = new_entries(row, seed)
    if row["status"] != status:
        problems.append(f"status {row['status']}, not {status}")
    if tuple(e["type"] for e in added) != tuple(kinds):
        problems.append(f"new entries {[e['type'] for e in added]}, not {list(kinds)}")
    if row["history"][len(added):] != seed["history"]:
        problems.append("the history of the seed is changed")
    for e in added:
        if (e["id"], e["status"], e["user"]) != (row["id"], status, LOGIN):
            problems.append(f"a new entry has id, status or user {[e['id'], e['status'], e['user']]}")
    fixed = set(seed) - {"status", "history", "update_time"}
    if not kinds:
        fixed.add("update_time")
    problems += [f"column {name} is changed" for name in sorted(fixed) if row.get(name) != seed[name]]
    return problems


def masked(row, seed):
    """The row with '<run>' for each time that the run wrote: update_time and the new entries' times."""
    if row is None:
        return None
    row = dict(row)
    if row["update_time"] != seed["update_time"]:
        row["update_time"] = "<run>"
    count = len(new_entries(row, seed))
    row["history"] = [dict(e, update_time="<run>") if i < count else e for i, e in enumerate(row["history"])]
    return row


def differences(seed, route, driver, number_of_pass):
    """Each field of each alert in which the arms differ after one pass."""
    found = []
    for alert_id, start in seed.items():
        a, b = masked(route.get(alert_id), start), masked(driver.get(alert_id), start)
        if a is None or b is None:
            if a is not b:
                found.append({"pass": number_of_pass, "group": group_of(start), "id": alert_id, "field": "row",
                              "route": "gone" if a is None else "present",
                              "driver": "gone" if b is None else "present"})
            continue
        for name in sorted(start):
            if a.get(name) != b.get(name):
                found.append({"pass": number_of_pass, "group": group_of(start), "id": alert_id, "field": name,
                              "route": a.get(name), "driver": b.get(name)})
    extra = sorted((set(route) | set(driver)) - set(seed))
    if extra:
        raise RuntimeError(f"{len(extra)} alerts are in an arm and not in the seed")
    return found


def request_facts(seconds):
    return {"requests": len(seconds), "total_ms": round(sum(seconds) * 1000, 3),
            "longest_ms": round(max(seconds) * 1000, 3) if seconds else None}


def failure(status, body, phase=None):
    """A request that the application refused is a result of the pass, not an error of the trial."""
    facts = {"http_status": status, "message": str(body.get("message", ""))[:200]}
    return dict(facts, phase=phase) if phase else facts


def route_pass(http):
    start = time.monotonic()
    status, body = http("/management/housekeeping")
    seconds = [time.monotonic() - start]
    if status != 200 or body.get("status") != "ok":
        return dict(request_facts(seconds), failed=failure(status, body))
    return dict(request_facts(seconds), listed={name: len(body[name]) for name in ("expired", "unshelve", "unack")})


def driver_pass(http, batch):
    seconds, phases = [], {}
    for phase in PHASES:
        after, done, rejected = "", 0, 0
        for _ in range(MAX_STEPS):
            start = time.monotonic()
            status, body = http("/lab_housekeeping?" + urlencode({"phase": phase, "limit": batch, "after": after}))
            seconds.append(time.monotonic() - start)
            if status != 200:
                phases[phase] = {"alerts": done, "rejected": rejected}
                return dict(request_facts(seconds), phases=phases, failed=failure(status, body, phase))
            if body.get("status") != "ok" or body.get("phase") != phase:
                raise RuntimeError(f"The lab route gave an answer for another phase than {phase}")
            if "deleted" in body:
                count = body["deleted"]
            else:
                ids = body["ids"]
                count = len(ids)
                rejected += len(body["rejected"])
                if ids != sorted(ids) or (ids and ids[0] <= after):
                    raise RuntimeError(f"The lab route did not go forward by id in phase {phase}")
                after = ids[-1] if ids else after
            if count > batch:
                raise RuntimeError(f"The lab route did {count} alerts in one step, more than {batch}")
            done += count
            if count == 0:
                break
        else:
            raise RuntimeError(f"Phase {phase} did not end in {MAX_STEPS} steps")
        phases[phase] = {"alerts": done, "rejected": rejected}
    return dict(request_facts(seconds), phases=phases)


def run_housekeeping_trial(sql, clone, drop, serve, *, rows, batch):
    """Two passes of each arm on a new clone, the checks, and the differences between the arms.

    'serve(db)' is a context manager that gives http(path) -> (status, body) for an
    application on that database.
    """
    seed = snapshot(sql, "seed")
    counts = {name: 0 for name in GROUPS}
    for row in seed.values():
        counts[group_of(row)] += 1
    if set(counts.values()) != {rows}:
        raise RuntimeError(f"The seed does not have {rows} alerts in each group")
    states, passes = {}, {}
    for arm in ARMS:
        name = f"hk_{arm}"
        clone(name)
        try:
            with serve(name) as http:
                for number_of_pass in range(1, PASSES + 1):
                    wal = int(sql(name, WAL))
                    facts = route_pass(http) if arm == "route" else driver_pass(http, batch)
                    facts["wal_bytes"] = int(sql(name, WAL)) - wal
                    states[arm, number_of_pass] = snapshot(sql, name)
                    passes.setdefault(arm, []).append(facts)
        finally:
            drop(name)

    failures, recorded = [], {}
    for (arm, number_of_pass), state in states.items():
        for alert_id, start in seed.items():
            name = group_of(start)
            expect = GROUPS[name]["expect"]
            if expect is None:
                recorded.setdefault(name, {}).setdefault(alert_id, {}).setdefault(arm, []).append(
                    masked(state.get(alert_id), start))
                continue
            for problem in check_row(start, state.get(alert_id), expect[number_of_pass - 1]):
                failures.append({"arm": arm, "pass": number_of_pass, "group": name, "id": alert_id,
                                 "problem": problem})
    found = [d for number_of_pass in range(1, PASSES + 1)
             for d in differences(seed, states["route", number_of_pass], states["driver", number_of_pass],
                                  number_of_pass)]
    predicted = {name for name, spec in GROUPS.items() if spec["expect"] is not None}
    return {
        "rows_per_group": rows, "batch": batch, "passes": passes,
        "groups": {name: {"predicted": spec["expect"] is not None, "expect": spec["expect"]}
                   for name, spec in GROUPS.items()},
        "prediction_failures": failures,
        "arm_differences": found,
        "arm_differences_by_group": {name: sum(d["group"] == name for d in found) for name in GROUPS},
        "recorded": recorded,
        "masked_fields": "update_time of the alert when the run changed it, and update_time of each history "
                         "entry that is new since the seed. No other value is masked.",
        "verdict": {
            "each_pass_completed": not any("failed" in facts for arm in ARMS for facts in passes[arm]),
            "predictions_hold": not failures,
            "arms_equal_in_predicted_groups": not any(d["group"] in predicted for d in found),
        },
        "limits": "No desk load, no plugin that rejects, no stopped pass. Housekeeping has no tenant filter; "
                  "the two customers of the fixture only show that both are handled. The thresholds and "
                  "timeouts are those in 'settings', not the defaults of the product. A pass with 'failed' "
                  "stopped at a request that the application refused; its rows are checked as it left them. "
                  "The request times are one sample for each arm and pass, with no other load, and each "
                  "request also writes the time of use of the key. They show the size of one request and "
                  "are not a latency comparison.",
        "lab_route_differences": [
            "The lab route reads the due alerts again for each step. The real route reads its three lists "
            "before the first change.",
            "The lab route reports a rejected alert with HTTP 200. The real route answers 500 at the end.",
            "The lab route takes the thresholds from the configuration only.",
            "The lab route makes one request for each step, so its WAL bytes and times have one key "
            "write for each step. The real route has one for the pass.",
        ],
    }


@contextmanager
def daemon(args, env, cwd, logfile, pass_fds=()):
    with open(logfile, "wb") as log:
        proc = subprocess.Popen(args, cwd=cwd, env=env, stdout=log, stderr=log, start_new_session=True,
                                pass_fds=pass_fds)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()


def transport(port, key, timeout):
    """GET with the key. The body is parsed for each status, or is {} when it is not JSON."""
    def http(path):
        conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
        try:
            conn.request("GET", path, headers={"Accept": "application/json", "Authorization": "Key " + key})
            response = conn.getresponse()
            raw = response.read()
            try:
                body = json.loads(raw)
            except ValueError:
                body = {}
            return response.status, body if isinstance(body, dict) else {}
        finally:
            conn.close()
    return http


def log_errors(path):
    """The names of the exception classes in a service log. The log itself can have keys and values."""
    text = Path(path).read_text(errors="replace")
    return sorted(set(re.findall(r"^([\w.]+(?:Error|Exception|Violation|Failure|NotFound))\b", text, re.M)))


LAB_APP = """import os
from pathlib import Path
import alerta
from alerta.fastpath import create_app as factory
from housekeeping_driver import lab

def create_app():
    if Path(alerta.__file__).resolve().parent != Path(os.environ['LAB_CHECKOUT']) / 'alerta':
        raise RuntimeError('Wrong application source')
    app = factory()
    app.register_blueprint(lab)
    return app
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

    def cmd(name, *rest, extra=None, **kw):
        binary = str(pgdir / name)
        if name in ("psql", "createdb", "dropdb") and not Path(binary).is_file():
            binary = shutil.which(name) or binary
        return subprocess.run(
            [binary, *map(str, rest)], cwd=directory, env=dict(env, **(extra or {})), check=True, text=True,
            capture_output=True, timeout=900, **kw
        ).stdout.strip()

    def sql(db, statement):
        return cmd("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db, input=statement)

    def clone(name):
        cmd("createdb", "-T", "seed", name)

    def drop(name):
        cmd("dropdb", "--if-exists", name)

    commit = subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip()
    modified = bool(subprocess.check_output(
        ["git", "-C", str(ROOT), "status", "--porcelain", "--", "alerta", "bench/housekeeping_driver.py",
         "bench/housekeeping_trial.py"], text=True).strip())
    checkout.mkdir()
    with open(directory / "source.tar", "wb") as archive:
        subprocess.run(["git", "-C", str(ROOT), "archive", commit, "alerta"], stdout=archive, check=True)
    with tarfile.open(directory / "source.tar") as archive:
        archive.extractall(checkout, filter="data")
    driver = (ROOT / "bench" / "housekeeping_driver.py").read_bytes()
    (directory / "housekeeping_driver.py").write_bytes(driver)
    (directory / "lab_app.py").write_text(LAB_APP)
    (directory / "conf.py").write_text(
        "AUTH_REQUIRED = True\nALLOW_READONLY = False\nSIGNUP_ENABLED = False\nDEBUG = False\n"
        f"ADMIN_USERS = [{LOGIN!r}]\nALLOWED_ENVIRONMENTS = ['Production', 'Development']\n"
        + "".join(f"{name} = {value}\n" for name, value in SETTINGS.items()))
    key = []
    gunicorn = str(Path(sys.executable).parent / "gunicorn")

    @contextmanager
    def serve(db):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen(16)
            port = listener.getsockname()[1]
            log = directory / f"gunicorn_{db}.log"
            started = [gunicorn, "--workers", args.workers, "--threads", 1, "--timeout", args.request_timeout + 30,
                       "--bind", f"fd://{listener.fileno()}", "lab_app:create_app()"]
            with daemon(list(map(str, started)), dict(env, DATABASE_URL=url(db)), directory, log,
                        (listener.fileno(),)) as proc:
                ready = transport(port, key[0], 5)
                for _ in range(100):
                    if proc.poll() is not None:
                        raise RuntimeError(f"Gunicorn exited before it was ready {log_errors(log)}")
                    try:
                        if ready("/management/gtg")[0] == 200:
                            break
                    except (OSError, HTTPException):
                        pass
                    time.sleep(0.1)
                else:
                    raise RuntimeError(f"Gunicorn did not become ready {log_errors(log)}")
                yield transport(port, key[0], args.request_timeout)

    init = ["--no-locale", "--encoding=UTF8", "--auth-local=peer", "--auth-host=reject", "-D", directory / "pg"]
    if os.environ.get("FASTPATH_PG_SHAREDIR"):
        init += ["-L", os.environ["FASTPATH_PG_SHAREDIR"]]
    cmd("initdb", *init)
    cmd("pg_ctl", "-D", directory / "pg", "-l", directory / "pg.log", "-w", "-o",
        f"-h '' -p {PORT} -k {directory} -c max_connections=32 -c shared_buffers=128MB -c autovacuum=off", "start")
    try:
        cmd("createdb", "seed")
        # The key command starts the application, which makes the schema, and stores one key
        # in the seed. Each clone then has that key.
        created = subprocess.run(
            [str(Path(sys.executable).parent / "alertad"), "key", "--username", LOGIN,
             "--scope", "admin:management", "--scope", "read:alerts", "--scope", "write:alerts", "--duration", "7200"],
            cwd=directory, env=dict(env, DATABASE_URL=url("seed")), check=True, text=True, capture_output=True,
            timeout=90).stdout.strip()
        if len(created) != 40:
            raise RuntimeError("Expected one disposable key")
        key.append(created)
        sql("seed", fixture_sql(args.rows))
        sql("seed", "VACUUM ANALYZE alerts")
        report = run_housekeeping_trial(sql, clone, drop, serve, rows=args.rows, batch=args.batch)
        report.update(
            schema=1,
            source={"commit": commit, "modified": modified, "driver_sha256": sha256(driver).hexdigest()},
            settings=SETTINGS,
            gunicorn={"workers": args.workers, "threads": 1, "worker_class": "sync"},
            postgres=cmd("postgres", "--version"),
            cluster_filesystem=subprocess.run(["stat", "-f", "-c", "%T", str(directory / "pg")],
                                              capture_output=True, text=True).stdout.strip() or None,
        )
        return report
    finally:
        cmd("pg_ctl", "-D", directory / "pg", "-m", "fast", "-w", "stop")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--disposable-local", action="store_true", required=True)
    parser.add_argument("--rows", type=int, choices=(10, 50, 500), default=50, help="Alerts in each group")
    parser.add_argument("--batch", type=int, choices=(1, 7, 20, 100), default=20,
                        help="Alerts in one step of the lab route")
    parser.add_argument("--workers", type=int, choices=(1, 2, 4), default=2)
    parser.add_argument("--request-timeout", type=int, choices=(60, 300, 900), default=300,
                        help="Seconds that one housekeeping request can take")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="fp-housekeeping-") as directory:
        report = lab(Path(directory), args)
    print(json.dumps(report, separators=(",", ":")))
    if not (report["verdict"]["predictions_hold"] and report["verdict"]["each_pass_completed"]):
        sys.exit("A pass failed or a predicted group has another outcome; the report has each case.")


if __name__ == "__main__":
    main()
