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

Without --desk the trial has no desk load. It decides if the fixture and the two arms
behave as read. Codex ran that part on PostgreSQL 18.7 at commit fcb2a7f: the 12 predicted
groups passed, and the arms differed only in the group due_twice.

With --desk an authenticated desk client works during the first pass of each arm. It has
its own customer, key and login. In an open loop it offers one request at a fixed interval:
an ACK of a new alert with its own text, then a read of that alert. An offer whose time
passes while the request before it is in flight is a missed offer. Each clone has an idle
interval, the first pass, and a second idle interval; a request counts for an interval only
when it starts and ends inside it. The second pass runs without the desk, for the checks.
The report gives no latency statement unless each gate in 'gates' is true.

Without --plugin-case no plugin rejects and no pass is stopped by the trial. A pass that
the application refuses is recorded and makes its gate false.

With --plugin-case (not with --desk) the lab plugin in bench/housekeeping_plugin.py works
in both arms, and the fixture has more groups for it:

  reject  one group that the plugin rejects before the change, and one group that it
          rejects after the change is stored. The real route goes on and answers 500 at
          the end of each pass; the lab route reports each rejection with HTTP 200.
  stop    one group of shelved alerts, due for the shelve timeout, for which the plugin
          raises an error. The two lists of timeouts are in the order of the id, so each
          alert has a predicted outcome: an alert of the unshelve list before the first
          alert of this group is changed, and the alerts after it and all of the
          un-acknowledge list stay as they are, in each pass. A pass of each arm stops with
          HTTP 500.

The answer of each pass is then a predicted value, and the gate each_pass_completed is
replaced by pass_results_as_predicted. A pass that a worker timeout or a kill stops from
outside is not in this trial.
"""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
import json
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
from statistics import median
import subprocess
import sys
import tarfile
import tempfile
import threading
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

DESK_LOGIN = "desk@example.invalid"
DESK_CUSTOMER = "desk"
CONTROL_CUSTOMER = "other"
DESK_GROUPS = ("desk", "control")
DESK_TEXT = "lab desk ack "
CONTROL_ROWS = 50
MIN_SAMPLES = 20  # No p95, and no latency statement, with fewer requests in one interval
IDLE_MISS_LIMIT = 0.05  # Share of missed offers that an idle interval can have
WARM_SECONDS = 1  # The desk works this long before the first interval starts
SAMPLE_SECONDS = 0.1  # Interval of the reads of the longest open transaction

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


# Groups that only --plugin-case adds. Their origin ('hk-' and the name) selects the case in
# bench/housekeeping_plugin.py. Each is due like the group of the product that it copies.
PLUGIN_CASES = ("reject", "stop")
CASE_GROUPS = {
    "reject": {
        "reject_before": dict(GROUPS["expire"], expect=(SAME, SAME)),
        "reject_after": dict(GROUPS["expire"]),
    },
    "stop": {
        # The first hex digit of each id is 8, so that the first alert of this group is near the
        # middle of the unshelve list and alerts of 'unshelve' are on both sides of it.
        "stop_unshelve": dict(GROUPS["unshelve"], expect=(SAME, SAME), id_first="8"),
    },
}
PLUGIN_TEXTS = {
    "reject_before": "lab plugin: rejected before the change",
    "reject_after": "lab plugin: rejected after the change",
    "stop": "lab plugin: error before the change",
}
HOUSEKEEPING_FAILED = "housekeeping failed"  # The message of the real route when an alert was rejected


def groups_for(case=None):
    return dict(GROUPS, **CASE_GROUPS[case]) if case else GROUPS


def expectations(seed, case=None):
    """The predicted outcome of each alert of the seed (None: recorded only).

    With the case 'stop' the two lists of timeouts stop at the first alert of stop_unshelve
    (the lowest id), in each pass and in each arm: the earlier alerts of the unshelve list
    are changed in pass 1, and the later ones and each alert of the unack list stay.
    """
    groups = groups_for(case)
    out = {alert_id: groups[group_of(row)]["expect"] for alert_id, row in seed.items()}
    if case == "stop":
        first = min(alert_id for alert_id, row in seed.items() if group_of(row) == "stop_unshelve")
        for alert_id, row in seed.items():
            name = group_of(row)
            if name == "unack" or (name == "unshelve" and alert_id > first):
                out[alert_id] = (SAME, SAME)
    return out


def pass_result_problems(case, rows, passes):
    """Each difference between the answers of the passes and the answers that the case predicts."""
    problems = []

    def check(arm, number_of_pass, name, found, expected):
        if found != expected:
            problems.append({"arm": arm, "pass": number_of_pass, "fact": name, "found": found,
                             "expected": expected})

    for number_of_pass, facts in enumerate(passes["route"], 1):
        failed = facts.get("failed") or {}
        check("route", number_of_pass, "http_status", failed.get("http_status", 200), 500)
        if case == "reject":
            check("route", number_of_pass, "message", failed.get("message"), HOUSEKEEPING_FAILED)
            check("route", number_of_pass, "errors", failed.get("errors"), (2 if number_of_pass == 1 else 1) * rows)
        else:
            check("route", number_of_pass, "message_has_plugin_text",
                  PLUGIN_TEXTS["stop"] in failed.get("message", ""), True)
    for number_of_pass, facts in enumerate(passes["driver"], 1):
        failed = facts.get("failed") or {}
        if case == "reject":
            check("driver", number_of_pass, "http_status", failed.get("http_status", 200), 200)
            check("driver", number_of_pass, "rejected_in_expire",
                  facts.get("phases", {}).get("expire", {}).get("rejected"),
                  (2 if number_of_pass == 1 else 1) * rows)
        else:
            check("driver", number_of_pass, "http_status", failed.get("http_status", 200), 500)
            check("driver", number_of_pass, "phase", failed.get("phase"), "unshelve")
            check("driver", number_of_pass, "message_has_plugin_text",
                  PLUGIN_TEXTS["stop"] in failed.get("message", ""), True)
    return problems


def number(value):
    return "NULL" if value is None else str(int(value))


TENANTS = "CASE WHEN i % 2 = 0 THEN 'east' ELSE 'west' END"


def group_sql(name, spec, rows, customer=TENANTS):
    ago = "(NOW() at time zone 'utc') - interval '1 second' * "
    history = ", ".join(
        f"ROW(id, 'HkEvent', '{e['severity']}', '{e['status']}', '1', 'synthetic seed', '{e['type']}', "
        f"{ago}{int(e['age'])}, 'seed', {number(e['timeout'])})::history" for e in spec["history"])
    created = max(e["age"] for e in spec["history"])
    return f"""
    INSERT INTO alerts(id,resource,event,environment,severity,correlate,status,service,
        "group",value,text,tags,attributes,origin,type,create_time,timeout,customer,duplicate_count,
        repeat,previous_severity,trend_indication,receive_time,last_receive_id,last_receive_time,
        update_time,history)
    SELECT id, 'hk-{name}-' || i, 'HkEvent', 'Production', '{spec['severity']}', '{{}}', '{spec['status']}',
        ARRAY['Lab'], 'lab', '1', 'synthetic fixture', '{{}}', '{{}}', 'hk-{name}', 'exceptionAlert',
        {ago}{int(created)}, {number(spec['timeout'])},
        {customer}, 0, false, 'normal', 'noChange',
        {ago}{int(created)}, id, {ago}{int(spec['last_receive_age'])}, {ago}{int(spec['update_age'])},
        ARRAY[{history}]
    FROM (SELECT i, {id_sql(name, spec)} AS id FROM generate_series(1, {int(rows)}) AS i) s;"""


def id_sql(name, spec):
    """The id of alert i of a group: a UUID text from the name. A group with 'id_first' has that
    hex digit in place of the first one; the length and the form stay the same."""
    made = f"md5('hk-{name}-' || i)::uuid::text"
    first = spec.get("id_first")
    if first is None:
        return made
    if not re.fullmatch(r"[0-9a-f]", first):
        raise ValueError("id_first must be one lowercase hex digit")
    return f"'{first}' || substr({made}, 2)"


def fixture_sql(rows, groups=GROUPS):
    """One INSERT for each group, with 'rows' alerts and all times as an age before now (UTC).

    Each alert has its own resource: the application reads the history of an alert by
    environment, resource and event, in the order of the entry times.
    """
    return "\n".join(group_sql(name, spec, rows) for name, spec in groups.items())


# The alerts of the desk and of another tenant. Housekeeping must leave both as they are:
# open, received one hour ago, with a timeout of one day.
QUIET = group("open", HOUR, DAY, [entry("open", "new", HOUR)], (SAME, SAME))


def desk_fixture_sql(desk_rows, control_rows=CONTROL_ROWS):
    return "\n".join((group_sql("desk", QUIET, desk_rows, f"'{DESK_CUSTOMER}'"),
                      group_sql("control", QUIET, control_rows, f"'{CONTROL_CUSTOMER}'")))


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
    if isinstance(body.get("errors"), list):
        facts["errors"] = len(body["errors"])  # The real route lists each rejected alert there.
    return dict(facts, phase=phase) if phase else facts


def route_pass(http, clock=time.monotonic, spans=None):
    """One request to the real route. 'spans' gets the start and the end of each request."""
    start = clock()
    status, body = http("/management/housekeeping")
    end = clock()
    seconds = [end - start]
    if spans is not None:
        spans.append((start, end))
    if status != 200 or body.get("status") != "ok":
        return dict(request_facts(seconds), failed=failure(status, body))
    return dict(request_facts(seconds), listed={name: len(body[name]) for name in ("expired", "unshelve", "unack")})


def driver_pass(http, batch, clock=time.monotonic, spans=None):
    seconds, phases = [], {}
    for phase in PHASES:
        after, done, rejected = "", 0, 0
        for _ in range(MAX_STEPS):
            start = clock()
            status, body = http("/lab_housekeeping?" + urlencode({"phase": phase, "limit": batch, "after": after}))
            end = clock()
            seconds.append(end - start)
            if spans is not None:
                spans.append((start, end))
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


def run_housekeeping_trial(sql, clone, drop, serve, *, rows, batch, case=None):
    """Two passes of each arm on a new clone, the checks, and the differences between the arms.

    'serve(db)' is a context manager that gives http(path) -> (status, body) for an
    application on that database. 'case' is None or one of PLUGIN_CASES; the application
    must then have the lab plugin.
    """
    groups = groups_for(case)
    seed = snapshot(sql, "seed")
    expected = expectations(seed, case)
    counts = {name: 0 for name in groups}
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
            expect = expected[alert_id]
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
    predicted = {name for name, spec in groups.items() if spec["expect"] is not None}
    report = {
        "rows_per_group": rows, "batch": batch, "passes": passes,
        "groups": {name: {"predicted": spec["expect"] is not None, "expect": spec["expect"]}
                   for name, spec in groups.items()},
        "prediction_failures": failures,
        "arm_differences": found,
        "arm_differences_by_group": {name: sum(d["group"] == name for d in found) for name in groups},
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
    if case:
        problems = pass_result_problems(case, rows, passes)
        verdict = report["verdict"]
        del verdict["each_pass_completed"]
        verdict["pass_results_as_predicted"] = not problems
        if case == "stop":
            first = min(i for i, row in seed.items() if group_of(row) == "stop_unshelve")
            sides = [i < first for i, row in seed.items() if group_of(row) == "unshelve"]
            verdict["stop_has_alerts_before_and_after"] = any(sides) and not all(sides)
        changed = {group_of(seed[i]): 0 for i in expected if expected[i] not in (None, (SAME, SAME))}
        for alert_id, expect in expected.items():
            if expect not in (None, (SAME, SAME)):
                changed[group_of(seed[alert_id])] += 1
        report["plugin_case"] = {
            "case": case, "plugin": "bench/housekeeping_plugin.py", "texts": PLUGIN_TEXTS,
            "pass_result_problems": problems,
            "alerts_predicted_to_change_or_go": changed,
            "rule_of_the_lab_caller": "A step of the lab route that does not answer 200 ends the pass of that "
                                      "arm; the next pass starts again with the first phase.",
        }
        report["limits"] = (
            "No desk load. One plugin case for each run, from bench/housekeeping_plugin.py, and no other "
            "plugin of the lab. A pass that a worker timeout or a kill stops from outside is not covered. "
            "In the case 'stop' the error is in the unshelve list, which the product reads in the order of "
            "the id; an error in the list of expiry, which has no order, is not covered. The thresholds and "
            "timeouts are those in 'settings'. The request times are one sample and are not a latency "
            "comparison.")
    return report


def percentile(values, share):
    """Nearest rank: the smallest value with at least 'share' of the values at or below it."""
    ordered = sorted(values)
    return ordered[math.ceil(share * len(ordered)) - 1]


def distribution(millis):
    facts = {"n": len(millis)}
    if millis:
        facts["p50_ms"] = round(percentile(millis, 0.50), 3)
    if len(millis) >= MIN_SAMPLES:
        facts["p95_ms"] = round(percentile(millis, 0.95), 3)
    return facts


def attempt(desk, method, path, payload=None):
    """A desk request. A transport error or a timeout is a counted result (status None)."""
    try:
        return desk(method, path, payload)
    except (OSError, HTTPException):
        return None, {}


def desk_once(desk, alert_id, clock):
    """ACK one alert with its own text, then read it back. The two requests are timed apart."""
    start = clock()
    status, body = attempt(desk, "PUT", f"/alert/{alert_id}/action",
                           {"action": "ack", "text": DESK_TEXT + alert_id, "timeout": DAY})
    middle = clock()
    admitted = status == 200 and body.get("status") == "ok"
    read, confirmed = None, False
    if admitted:
        read, body = attempt(desk, "GET", f"/alert/{alert_id}")
        alert = body.get("alert")
        # The answer must be this alert of the desk's customer, not only some acknowledged alert.
        confirmed = read == 200 and isinstance(alert, dict) and (
            alert.get("id"), alert.get("customer"), alert.get("status")) == (alert_id, DESK_CUSTOMER, "ack")
    return {"id": alert_id, "start": start, "middle": middle, "end": clock(), "ack_status": status,
            "read_status": read, "admitted": admitted, "confirmed": confirmed}


def desk_loop(desk, ids, clock, pause, stopped, interval):
    """Open loop: one offer at each multiple of 'interval', each alert id one time.

    The loop does one request at a time. An offer whose time passed while a request was in
    flight is missed; the next request then goes out at once, for the newest offer.
    """
    offers, samples, exhausted = [], [], False
    origin, count = clock(), 0
    while not stopped():
        due = origin + count * interval
        now = clock()
        if now < due:
            pause(due - now)
            continue
        late = int((now - due) / interval)
        offers += [{"due": origin + (count + j) * interval, "taken": False} for j in range(late)]
        count += late
        if not ids:
            exhausted = True
            break
        offers.append({"due": origin + count * interval, "taken": True})
        count += 1
        samples.append(desk_once(desk, ids.pop(), clock))
    return {"offers": offers, "samples": samples, "exhausted": exhausted}


def sample_loop(longest, clock, pause, stopped):
    """Read the age of the oldest open transaction until the stop. Each read is one sample."""
    samples = []
    while not stopped():
        samples.append((clock(), longest()))
        pause(SAMPLE_SECONDS)
    return samples


def inside(sample, first, last):
    """True when the request lies fully in the interval. A request is in one interval at most.

    The start limit is in the interval and the end limit is not, for the start of a request.
    Thus a request with no duration at a limit is in the interval that starts there, and at
    the last limit it is in no interval. A request with a duration that ends at a limit is
    in the interval that ends there.
    """
    return first <= sample["start"] < last and sample["end"] <= last


def largest(values):
    """The largest value that was observed, or None when no value was observed. Zero is a value."""
    seen = [value for value in values if value is not None]
    return max(seen) if seen else None


def interval_facts(load, watched, span, steps=None):
    """The desk's result for one interval. A request counts only when it lies fully inside."""
    first, last = span
    offers = [o for o in load["offers"] if first <= o["due"] < last]
    samples = [x for x in load["samples"] if inside(x, first, last)]
    # A read at a limit is in the interval that starts there; at the last limit it is in no interval.
    ages = [age for at, age in watched if first <= at < last]
    facts = {
        "seconds": round(last - first, 3),
        "offers": len(offers),
        "missed_offers": sum(not o["taken"] for o in offers),
        "requests": len(samples),
        "admitted": sum(x["admitted"] for x in samples),
        "readbacks": sum(x["confirmed"] for x in samples),
        "failed": sum(not x["confirmed"] for x in samples),
        "ack_ms": distribution([(x["middle"] - x["start"]) * 1000 for x in samples if x["admitted"]]),
        "ack_and_read_ms": distribution([(x["end"] - x["start"]) * 1000 for x in samples if x["confirmed"]]),
        # A lower bound: an open transaction is seen only at a read, one each SAMPLE_SECONDS.
        "longest_open_transaction_ms": round(max(ages) * 1000, 3) if ages else None,
        "transaction_reads": len(ages),
    }
    if steps is not None:
        facts["requests_that_overlap_a_step"] = sum(
            any(x["start"] < end and x["end"] > start for start, end in steps) for x in samples)
    return facts


def placement(sample, limits):
    """Where a request lies against the four limits (begin, start, end, finish) of the intervals."""
    begin, finish = limits[0], limits[-1]
    if any(inside(sample, first, last) for first, last in zip(limits, limits[1:])):
        return "interval"
    if sample["end"] <= begin:
        return "warm_up"
    if sample["start"] >= finish:
        return "after"
    return "across"


def outside_facts(samples, limits):
    """The requests in no interval, each in one class, and their failures.

    'interval_facts' counts only a request that lies fully inside an interval. A failure of
    one of the other requests is counted here, so no request is without a record.
    """
    names = {"warm_up": "in_the_warm_up", "across": "across_a_limit", "after": "after_the_last_interval"}
    facts = {name: {"requests": 0, "ack_not_admitted": 0, "readback_without_answer": 0,
                    "readback_with_another_answer": 0} for name in names.values()}
    for sample in samples:
        where = placement(sample, limits)
        if where == "interval":
            continue
        mine = facts[names[where]]
        mine["requests"] += 1
        if not sample["admitted"]:
            mine["ack_not_admitted"] += 1
        elif not sample["confirmed"]:
            mine["readback_without_answer" if sample["read_status"] is None
                 else "readback_with_another_answer"] += 1
    return facts


def loaded_pass(arm, http, desk, longest, ids, *, batch, idle_seconds, interval, clock=time.monotonic):
    """Idle interval, the first pass, idle interval, with the desk and the transaction reads active."""
    stop, steps = threading.Event(), []
    with ThreadPoolExecutor(2) as pool:
        load = pool.submit(desk_loop, desk, ids, clock, stop.wait, stop.is_set, interval)
        watch = pool.submit(sample_loop, longest, clock, stop.wait, stop.is_set)
        try:
            stop.wait(min(WARM_SECONDS, idle_seconds))  # The first requests are in no interval.
            begin = clock()
            stop.wait(idle_seconds)
            start = clock()
            facts = (route_pass(http, clock, steps) if arm == "route"
                     else driver_pass(http, batch, clock, steps))
            end = clock()
            stop.wait(idle_seconds)
            finish = clock()
        finally:
            stop.set()
        load, watched = load.result(), watch.result()
    spans = {"idle_before": (begin, start), "pass": (start, end), "idle_after": (end, finish)}
    intervals = {name: interval_facts(load, watched, span, steps if name == "pass" else None)
                 for name, span in spans.items()}
    outside = outside_facts(load["samples"], (begin, start, end, finish))
    desk_facts = {"intervals": intervals, "requests": len(load["samples"]),
                  "requests_in_the_intervals": sum(i["requests"] for i in intervals.values()),
                  "requests_in_the_warm_up": outside["in_the_warm_up"]["requests"],
                  "requests_across_a_limit": outside["across_a_limit"]["requests"],
                  "requests_after_the_last_interval": outside["after_the_last_interval"]["requests"],
                  "outside_the_intervals": outside,
                  "readbacks_failed": sum(x["admitted"] and not x["confirmed"] for x in load["samples"]),
                  "exhausted": load["exhausted"]}
    return facts, desk_facts, load["samples"]


def split(state):
    """The alerts of the 16 groups, of the desk, and of the other tenant."""
    parts = {"desk": {}, "control": {}, None: {}}
    for alert_id, row in state.items():
        name = group_of(row)
        parts[name if name in DESK_GROUPS else None][alert_id] = row
    return parts[None], parts["desk"], parts["control"]


def check_desk(seed, state, samples):
    """Problems of the desk's and the other tenant's alerts, by a read of the table.

    An admitted alert has exactly one new entry, of the desk, with its own text. An alert
    that the desk did not take is as in the seed, and so is each alert of the other tenant.
    The desk's text is in no other alert. A request without an answer can have taken effect
    or not; those alerts are counted in 'unsure' and must be one of the two.
    """
    _, desk_seed, control_seed = split(seed)
    main, desk_rows, control_rows = split(state)
    by_id = {x["id"]: x for x in samples}
    problems, unsure = [], 0
    for alert_id, start in desk_seed.items():
        row, sample = desk_rows.get(alert_id), by_id.get(alert_id)
        added = new_entries(row, start) if row else []
        acked = bool(row) and row["status"] == "ack" and len(added) == 1 and (
            added[0]["type"], added[0]["status"], added[0]["text"], added[0]["user"], added[0]["id"]
        ) == ("ack", "ack", DESK_TEXT + alert_id, DESK_LOGIN, alert_id) and row["history"][1:] == start["history"] \
            and all(row.get(name) == start[name] for name in set(start) - {"status", "history", "update_time"})
        if sample is None:
            if row != start:
                problems.append({"id": alert_id, "problem": "an alert that the desk did not take is changed"})
        elif sample["admitted"]:
            if not acked:
                problems.append({"id": alert_id, "problem": "an admitted ACK is not one entry of the desk"})
        else:
            unsure += 1
            if not acked and row != start:
                problems.append({"id": alert_id, "problem": "a failed ACK left another state"})
    for alert_id, start in control_seed.items():
        if control_rows.get(alert_id) != start:
            problems.append({"id": alert_id, "problem": "an alert of the other tenant is changed"})
    for group_rows in (main, control_rows):
        for alert_id, row in group_rows.items():
            if any(str(e.get("text", "")).startswith(DESK_TEXT) for e in row["history"]):
                problems.append({"id": alert_id, "problem": "the desk's text is in an alert outside the desk"})
    return problems, unsure


def signature(row):
    return None if row is None else [row["status"], [e["type"] for e in row["history"]]]


def run_desk_trial(sql, clone, drop, serve, sampler, *, rows, batch, repetitions, idle_seconds, interval,
                   clock=time.monotonic):
    """The two arms with a desk during the first pass, on new clones, in a rotated order.

    'serve(db)' gives (http, desk): http(path) for the management key and
    desk(method, path, payload) for the desk key. 'sampler(db)' gives a function that reads
    the age in seconds of the oldest open transaction of that database.
    """
    seed = snapshot(sql, "seed")
    main_seed, desk_seed, control_seed = split(seed)
    counts = Counter(group_of(row) for row in main_seed.values())
    if dict(counts) != {name: rows for name in GROUPS}:
        raise RuntimeError(f"The seed does not have {rows} alerts in each group")
    if not desk_seed or not control_seed:
        raise RuntimeError("The seed has no alerts for the desk or for the other tenant")
    predicted = {name for name, spec in GROUPS.items() if spec["expect"] is not None}
    clones, failures, found, desk_problems, isolation = [], [], [], [], []
    outcomes = {name: {arm: {} for arm in ARMS} for name in GROUPS if name not in predicted}
    for repetition in range(repetitions):
        states = {}
        for arm in (ARMS if repetition % 2 == 0 else ARMS[::-1]):
            name = f"hk_{arm}_{repetition}"
            clone(name)
            try:
                with serve(name) as (http, desk), sampler(name) as longest:
                    other = attempt(desk, "GET", "/alert/" + min(control_seed))[0]
                    own = attempt(desk, "GET", "/alert/" + min(desk_seed))[0]
                    isolation.append({"arm": arm, "repetition": repetition, "other_tenant_read": other,
                                      "own_read": own})
                    ids = sorted(desk_seed, reverse=True)
                    wal = int(sql(name, WAL))
                    first, desk_facts, samples = loaded_pass(
                        arm, http, desk, longest, ids, batch=batch, idle_seconds=idle_seconds,
                        interval=interval, clock=clock)
                    first["wal_bytes_with_desk"] = int(sql(name, WAL)) - wal
                    states[arm, 1] = snapshot(sql, name)
                    wal = int(sql(name, WAL))
                    second = route_pass(http) if arm == "route" else driver_pass(http, batch)
                    second["wal_bytes"] = int(sql(name, WAL)) - wal
                    states[arm, 2] = snapshot(sql, name)
            finally:
                drop(name)
            unsure = 0
            for number_of_pass in (1, 2):
                problems, unsure = check_desk(seed, states[arm, number_of_pass], samples)
                desk_problems += [dict(p, arm=arm, repetition=repetition, **{"pass": number_of_pass})
                                  for p in problems]
            clones.append({"arm": arm, "repetition": repetition, "passes": [first, second], "desk": desk_facts,
                           "desk_requests_without_answer": unsure})
            both = [split(states[arm, n])[0] for n in (1, 2)]
            for alert_id, start in main_seed.items():
                group_name = group_of(start)
                expect = GROUPS[group_name]["expect"]
                rows_now = [state.get(alert_id) for state in both]
                if expect is None:
                    key = json.dumps([signature(row) for row in rows_now])
                    seen = outcomes[group_name][arm].setdefault(key, {"alerts": 0, "example": None})
                    seen["alerts"] += 1
                    seen["example"] = seen["example"] or [masked(row, start) for row in rows_now]
                    continue
                for number_of_pass, row in enumerate(rows_now, 1):
                    failures += [{"arm": arm, "repetition": repetition, "pass": number_of_pass,
                                  "group": group_name, "id": alert_id, "problem": problem}
                                 for problem in check_row(start, row, expect[number_of_pass - 1])]
        for number_of_pass in (1, 2):
            found += [dict(d, repetition=repetition) for d in differences(
                main_seed, split(states["route", number_of_pass])[0], split(states["driver", number_of_pass])[0],
                number_of_pass)]

    by_group = {name: sum(d["group"] == name for d in found) for name in GROUPS}
    idle = [c["desk"]["intervals"][name] for c in clones for name in ("idle_before", "idle_after")]
    loaded = [c["desk"]["intervals"]["pass"] for c in clones]
    gates = {
        "each_pass_completed": not any("failed" in facts for c in clones for facts in c["passes"]),
        "no_alert_rejected": not any(phase["rejected"] for c in clones for facts in c["passes"]
                                     for phase in facts.get("phases", {}).values()),
        "predictions_hold": not failures,
        "arms_equal_in_predicted_groups": not any(by_group[name] for name in predicted),
        "tenant_isolation_holds": all(i["other_tenant_read"] == 404 and i["own_read"] == 200 for i in isolation),
        "desk_alerts_correct": not desk_problems,
        "each_desk_request_answered": not any(c["desk_requests_without_answer"] for c in clones)
                                      and not any(i["failed"] for i in idle + loaded)
                                      and not any(c["desk"]["readbacks_failed"] for c in clones),
        "desk_alerts_enough": not any(c["desk"]["exhausted"] for c in clones),
        "idle_desk_keeps_its_interval": all(
            i["offers"] and i["missed_offers"] <= IDLE_MISS_LIMIT * i["offers"] for i in idle),
        "enough_requests_in_each_interval": all(i["ack_and_read_ms"]["n"] >= MIN_SAMPLES for i in idle + loaded),
    }

    def middle(values):
        return round(median(values), 3) if values else None

    summary = {}
    if all(gates.values()):
        for arm in ARMS:
            mine = [c["desk"]["intervals"] for c in clones if c["arm"] == arm]
            summary[arm] = {
                name: {
                    "ack_p50_ms": middle([i[name]["ack_ms"]["p50_ms"] for i in mine]),
                    "ack_p95_ms": middle([i[name]["ack_ms"]["p95_ms"] for i in mine]),
                    "ack_and_read_p50_ms": middle([i[name]["ack_and_read_ms"]["p50_ms"] for i in mine]),
                    "ack_and_read_p95_ms": middle([i[name]["ack_and_read_ms"]["p95_ms"] for i in mine]),
                    "missed_offers": sum(i[name]["missed_offers"] for i in mine),
                    "offers": sum(i[name]["offers"] for i in mine),
                    "longest_open_transaction_ms": largest(
                        i[name]["longest_open_transaction_ms"] for i in mine),
                    "transaction_reads": sum(i[name]["transaction_reads"] for i in mine),
                    "seconds": middle([i[name]["seconds"] for i in mine]),
                } for name in ("idle_before", "pass", "idle_after")}
    return {
        "mode": "desk", "rows_per_group": rows, "batch": batch, "repetitions": repetitions,
        "idle_seconds": idle_seconds, "offer_interval_ms": round(interval * 1000, 3),
        "desk_alerts": len(desk_seed), "other_tenant_alerts": len(control_seed),
        "gate_limits": {"least_requests_in_an_interval": MIN_SAMPLES,
                        "largest_share_of_missed_offers_when_idle": IDLE_MISS_LIMIT},
        "clones": clones,
        "gates": gates,
        "summary": summary,
        "summary_note": "Each value is the median over the clones of one arm of that clone's percentile; "
                        "missed offers and offers are sums, the longest open transaction is the largest "
                        "read and is null when the interval had no read; transaction_reads is the count of "
                        "the reads. 'summary' is empty when a gate is false; the values of each clone and "
                        "interval are in 'clones' in each case.",
        "groups": {name: {"predicted": name in predicted, "expect": spec["expect"]} for name, spec in GROUPS.items()},
        "prediction_failures": failures,
        "arm_differences_by_group": by_group,
        "arm_differences_in_predicted_groups": [d for d in found if d["group"] in predicted],
        "recorded_outcomes": {
            name: {arm: [dict(seen, after_pass_1_and_2=json.loads(key)) for key, seen in sorted(arms[arm].items())]
                   for arm in ARMS} for name, arms in outcomes.items()},
        "policy_difference": "In the group due_twice an acknowledged alert is due for expiry and for the ACK "
                             "timeout in one pass. The real route expires it and then acknowledges it again; "
                             "bounded steps only expire it. 'recorded_outcomes' has the count for each arm. "
                             "This is a choice of behaviour, not a gate. The product is not changed.",
        "isolation": isolation,
        "desk_problems": desk_problems,
        "masked_fields": "update_time of the alert when the run changed it, and update_time of each history "
                         "entry that is new since the seed. No other value is masked.",
        "desk_note": "A readback is confirmed only when the answer has the requested id, the desk's customer "
                     "and the status ack. 'requests_across_a_limit' has only the requests that cross a limit "
                     "of an interval; the requests of the warm-up and those after the last interval have "
                     "their own counts. 'outside_the_intervals' has the failures of those requests. "
                     "'readbacks_failed' is for all requests of the clone and is a part of the gate "
                     "each_desk_request_answered.",
        "limits": "One desk client, one request at a time. No plugin rejects and the trial stops no pass. "
                  "The longest open transaction is a lower bound from one read (one psql process) each "
                  f"{SAMPLE_SECONDS} s. The lab route makes one request for each step, and each request "
                  "writes the key's time of use. The desk's alerts are never due, so the desk and "
                  "housekeeping do not change the same alert: the measurement has no conflict on one "
                  "row. CUSTOMER_VIEWS is on in this mode; it was off in the run "
                  "without the desk. Housekeeping has no tenant filter.",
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
    """A request with the key. The body is parsed for each status, or is {} when it is not JSON."""
    def http(path, method="GET", payload=None):
        conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
        try:
            headers = {"Accept": "application/json", "Authorization": "Key " + key}
            if payload is not None:
                headers["Content-Type"] = "application/json"
                payload = json.dumps(payload)
            conn.request(method, path, body=payload, headers=headers)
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


LONGEST = ("SELECT COALESCE(max(extract(epoch FROM clock_timestamp() - xact_start)), 0) FROM pg_stat_activity "
           "WHERE datname = current_database() AND pid <> pg_backend_pid() AND xact_start IS NOT NULL "
           "AND state <> 'idle';")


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

# Only with --plugin-case. The plugin goes into the registry of the application after the
# application loaded its own plugins, so it needs no entry point. With no routing rules the
# application runs each plugin in the registry for each alert.
LAB_APP_CASES = """import os
from pathlib import Path
import alerta
from alerta.app import plugins
from alerta.fastpath import create_app as factory
from housekeeping_driver import lab
from housekeeping_plugin import NAME, LabCases

def create_app():
    if Path(alerta.__file__).resolve().parent != Path(os.environ['LAB_CHECKOUT']) / 'alerta':
        raise RuntimeError('Wrong application source')
    app = factory()
    app.register_blueprint(lab)
    if plugins.rules is not None:
        raise RuntimeError('The lab plugin needs an application without routing rules')
    plugins.plugins[NAME] = LabCases()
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

    def binary(name):
        path = str(pgdir / name)
        if name in ("psql", "createdb", "dropdb") and not Path(path).is_file():
            path = shutil.which(name) or path
        return path

    def cmd(name, *rest, extra=None, **kw):
        return subprocess.run(
            [binary(name), *map(str, rest)], cwd=directory, env=dict(env, **(extra or {})), check=True, text=True,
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
         "bench/housekeeping_trial.py"] + (["bench/housekeeping_plugin.py"] if args.plugin_case else []),
        text=True).strip())
    checkout.mkdir()
    with open(directory / "source.tar", "wb") as archive:
        subprocess.run(["git", "-C", str(ROOT), "archive", commit, "alerta"], stdout=archive, check=True)
    with tarfile.open(directory / "source.tar") as archive:
        archive.extractall(checkout, filter="data")
    driver = (ROOT / "bench" / "housekeeping_driver.py").read_bytes()
    (directory / "housekeeping_driver.py").write_bytes(driver)
    plugin = None
    if args.plugin_case:
        plugin = (ROOT / "bench" / "housekeeping_plugin.py").read_bytes()
        (directory / "housekeeping_plugin.py").write_bytes(plugin)
    (directory / "lab_app.py").write_text(LAB_APP_CASES if args.plugin_case else LAB_APP)
    (directory / "conf.py").write_text(
        "AUTH_REQUIRED = True\nALLOW_READONLY = False\nSIGNUP_ENABLED = False\nDEBUG = False\n"
        f"ADMIN_USERS = {[LOGIN, DESK_LOGIN] if args.desk else [LOGIN]!r}\n"
        "ALLOWED_ENVIRONMENTS = ['Production', 'Development']\n"
        + ("CUSTOMER_VIEWS = True\n" if args.desk else "")
        + ("PLUGINS_RAISE_ON_ERROR = True\n" if args.plugin_case else "")
        + "".join(f"{name} = {value}\n" for name, value in SETTINGS.items()))
    key = []

    def issue_key(login, scopes, customer=None):
        """The key command starts the application, which makes the schema, and stores the key
        in the seed. Each clone then has that key."""
        made = [str(Path(sys.executable).parent / "alertad"), "key", "--username", login, "--duration", "7200"]
        for scope in scopes:
            made += ["--scope", scope]
        if customer:
            made += ["--customer", customer]
        value = subprocess.run(made, cwd=directory, env=dict(env, DATABASE_URL=url("seed")), check=True, text=True,
                               capture_output=True, timeout=90).stdout.strip()
        if len(value) != 40:
            raise RuntimeError("Expected one disposable key")
        return value
    gunicorn = str(Path(sys.executable).parent / "gunicorn")

    @contextmanager
    def started(db):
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
                yield port

    @contextmanager
    def serve(db):
        with started(db) as port:
            yield transport(port, key[0], args.request_timeout)

    @contextmanager
    def serve_desk(db):
        with started(db) as port:
            desk = transport(port, key[1], 30)
            yield (transport(port, key[0], args.request_timeout),
                   lambda method, path, payload=None: desk(path, method, payload))

    @contextmanager
    def sampler(db):
        """Each read is one psql process. That cost is the same in each interval and each arm."""
        yield lambda: float(sql(db, LONGEST))

    init = ["--no-locale", "--encoding=UTF8", "--auth-local=peer", "--auth-host=reject", "-D", directory / "pg"]
    if os.environ.get("FASTPATH_PG_SHAREDIR"):
        init += ["-L", os.environ["FASTPATH_PG_SHAREDIR"]]
    cmd("initdb", *init)
    cmd("pg_ctl", "-D", directory / "pg", "-l", directory / "pg.log", "-w", "-o",
        f"-h '' -p {PORT} -k {directory} -c max_connections=32 -c shared_buffers=128MB -c autovacuum=off", "start")
    try:
        cmd("createdb", "seed")
        key.append(issue_key(LOGIN, ("admin:management", "read:alerts", "write:alerts")))
        sql("seed", fixture_sql(args.rows, groups_for(args.plugin_case)))
        if args.desk:
            key.append(issue_key(DESK_LOGIN, ("read:alerts", "write:alerts"), DESK_CUSTOMER))
            sql("seed", desk_fixture_sql(args.desk_rows))
        sql("seed", "VACUUM ANALYZE alerts")
        if args.desk:
            report = run_desk_trial(sql, clone, drop, serve_desk, sampler, rows=args.rows, batch=args.batch,
                                    repetitions=args.repetitions, idle_seconds=args.idle_seconds,
                                    interval=args.offer_ms / 1000)
            report["settings_added"] = {"CUSTOMER_VIEWS": True, "FASTPATH_POOL_SIZE": "not set (product default)"}
        else:
            report = run_housekeeping_trial(sql, clone, drop, serve, rows=args.rows, batch=args.batch,
                                            case=args.plugin_case)
        source = {"commit": commit, "modified": modified, "driver_sha256": sha256(driver).hexdigest()}
        if plugin is not None:
            source["plugin_sha256"] = sha256(plugin).hexdigest()
        report.update(
            schema=3,
            source=source,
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
    parser.add_argument("--desk", action="store_true",
                        help="An authenticated desk client works during the first pass of each arm")
    parser.add_argument("--repetitions", type=int, choices=(2, 4, 6), default=4, help="With --desk: clones of each arm")
    parser.add_argument("--idle-seconds", type=int, choices=(2, 5, 10), default=5,
                        help="With --desk: the interval before and after the first pass")
    parser.add_argument("--offer-ms", type=int, choices=(20, 50, 100), default=50,
                        help="With --desk: the interval between two offers of the desk")
    parser.add_argument("--desk-rows", type=int, choices=(500, 2000, 8000), default=2000,
                        help="With --desk: the alerts that the desk can take in one clone")
    parser.add_argument("--plugin-case", choices=PLUGIN_CASES,
                        help="The lab plugin rejects ('reject') or stops a pass ('stop'); not with --desk")
    args = parser.parse_args()
    if args.plugin_case and args.desk:
        parser.error("--plugin-case and --desk are separate trials")
    with tempfile.TemporaryDirectory(prefix="fp-housekeeping-") as directory:
        report = lab(Path(directory), args)
    print(json.dumps(report, separators=(",", ":")))
    verdict = report["gates"] if args.desk else report["verdict"]
    if not all(verdict.values()):
        sys.exit("A gate is false; the report has each case.")


if __name__ == "__main__":
    main()
