"""Exercise the housekeeping trial's fixture, checks and loops without a server."""

from contextlib import contextmanager
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sys
import time
import types
import unittest
import uuid
import unittest.mock
from urllib.parse import parse_qs, urlsplit

from bench import housekeeping_trial as trial

ROOT = Path(__file__).resolve().parents[1]
DRIVER = (ROOT / "bench" / "housekeeping_driver.py").read_text()
BACKEND = (ROOT / "alerta" / "database" / "backends" / "postgres" / "base.py").read_text()
MARGIN = trial.HOUR


def seed_rows(rows=2, desk=0, control=0, case=None):
    """The rows that fixture_sql() describes, with ages in place of times."""
    out = {}
    groups = [(name, spec, rows) for name, spec in trial.groups_for(case).items()]
    groups += [("desk", trial.QUIET, desk), ("control", trial.QUIET, control)]
    for name, spec, count in groups:
        for i in range(1, count + 1):
            alert_id = f"{name}-{i:03}"
            out[alert_id] = {
                "id": alert_id, "origin": f"hk-{name}", "status": spec["status"], "severity": spec["severity"],
                "timeout": spec["timeout"], "last_receive_time": -spec["last_receive_age"],
                "update_time": -spec["update_age"],
                "history": [{"id": alert_id, "status": e["status"], "type": e["type"], "update_time": -e["age"],
                             "user": "seed", "text": "synthetic seed", "timeout": e["timeout"]}
                            for e in spec["history"]],
            }
    return out


def expiry_margin(spec):
    """Seconds by which the alert timeout has passed (negative: not yet), or None when it cannot pass."""
    if spec["status"] == "expired" or not spec["timeout"]:
        return None
    return spec["last_receive_age"] - spec["timeout"]


def entry_margins(spec, kind):
    if spec["status"] != {"ack": "ack", "shelve": "shelved"}[kind]:
        return []
    return [spec["update_age"] - e["timeout"] for e in spec["history"]
            if e["type"] == kind and e["status"] == spec["status"] and e["timeout"]]


def delete_margins(spec):
    margins = []
    if spec["status"] in ("closed", "expired"):
        margins.append(spec["last_receive_age"] - trial.SETTINGS["DELETE_EXPIRED_AFTER"])
    if spec["severity"] == "informational":
        margins.append(spec["last_receive_age"] - trial.SETTINGS["DELETE_INFO_AFTER"])
    return margins


class Model:
    """A small model of the two arms: it gives each alert the predicted outcome of its group.

    For the groups without a prediction, the real route changes the alert in each pass and
    the lab route only in the first one, so the arms differ there.
    """

    def __init__(self, rows=2, wrong=None, steps_over=False, refuse=None, desk=0, control=0, slow=0, leak=False,
                 another=None, only_first=False):
        self.refuse, self.slow, self.leak, self.slowed = refuse, slow, leak, set()
        self.another, self.only_first, self.first_put = another or {}, only_first, {}
        self.dbs = {"seed": seed_rows(rows, desk, control)}
        self.passes, self.wal, self.wrong, self.steps_over = {}, 0, wrong, steps_over
        self.dropped, self.requests = [], []

    def sql(self, db, statement):
        if statement == trial.WAL:
            self.wal += 1000
            return str(self.wal)
        self.assert_known(statement == trial.SNAPSHOT)
        if db != "seed":
            self.passes[db] = self.passes.get(db, 1) + 1  # A snapshot ends a pass.
        return "\n".join(json.dumps(row) for _, row in sorted(self.dbs[db].items()))

    @staticmethod
    def assert_known(known):
        if not known:
            raise AssertionError("unexpected statement")

    def clone(self, name):
        self.dbs[name] = copy.deepcopy(self.dbs["seed"])

    def drop(self, name):
        self.dropped.append(name)
        del self.dbs[name]

    def apply(self, db, alert_id, arm, number_of_pass):
        row = self.dbs[db].get(alert_id)
        name = alert_id.rsplit("-", 1)[0]
        if name in trial.DESK_GROUPS:
            return
        expect = trial.GROUPS[name]["expect"]
        if expect is None:
            if row is not None and (arm == "route" or number_of_pass == 1):
                self.change(row, "expired", "expired")
            return
        outcome = expect[number_of_pass - 1]
        if outcome == trial.GONE:
            self.dbs[db].pop(alert_id, None)
        elif row is not None and number_of_pass == 1 and outcome[1]:
            self.change(row, "closed" if self.wrong == (arm, name) else outcome[0], outcome[1][0])

    @staticmethod
    def change(row, status, kind, user=trial.LOGIN, text=""):
        row["status"], row["update_time"] = status, 5
        row["history"].insert(0, {"id": row["id"], "status": status, "type": kind, "update_time": 5,
                                  "user": user, "text": text, "timeout": 86400})

    @contextmanager
    def serve_desk(self, db):
        """The management client and a desk client that can see only the desk's alerts."""
        def desk(method, path, payload=None):
            alert_id = path.split("/")[2]
            row = self.dbs[db].get(alert_id)
            if row is None or not alert_id.startswith("desk-"):
                return 404, {"status": "error"}
            if method == "PUT":
                if self.refuse == "desk":
                    raise OSError("no answer")
                self.first_put.setdefault(db, alert_id)
                self.change(row, "ack", "ack", trial.DESK_LOGIN, payload["text"])
                if self.leak:
                    self.dbs[db]["control-001"]["history"][0]["text"] = payload["text"]
                return 200, {"status": "ok"}
            alert = {"id": alert_id, "customer": trial.DESK_CUSTOMER, "status": row["status"]}
            faulty = not self.only_first or self.first_put.get(db) == alert_id
            return 200, {"status": "ok", "alert": dict(alert, **(self.another if faulty else {}))}

        with self.serve(db) as http:
            yield http, desk

    @contextmanager
    def sampler(self, db):
        yield lambda: 0.25

    @contextmanager
    def serve(self, db):
        arm = db.split("_")[1]

        def http(path):
            self.requests.append((db, path))
            url = urlsplit(path)
            if self.slow and db not in self.slowed:
                self.slowed.add(db)  # The first request of the first pass takes some time.
                time.sleep(self.slow)
            if self.refuse == (db, self.passes.get(db, 1)):
                return 500, {"status": "error", "message": "stopped"}
            if url.path == "/management/housekeeping":
                number_of_pass = self.passes.get(db, 1)
                for alert_id in sorted(self.dbs[db]):
                    self.apply(db, alert_id, arm, number_of_pass)
                return 200, {"status": "ok", "expired": ["a"], "unshelve": [], "unack": ["b", "c"], "count": 3}
            query = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
            phase, limit, after = query["phase"], int(query["limit"]), query["after"]
            number_of_pass = self.passes.get(db, 1)
            todo = [i for i in sorted(self.dbs["seed"]) if self.phase_of(i, number_of_pass) == phase
                    and i > after and (i in self.dbs[db] or phase.startswith("delete"))]
            if phase.startswith("delete"):
                todo = [i for i in todo if i in self.dbs[db]][:limit + (1 if self.steps_over else 0)]
                for alert_id in todo:
                    self.apply(db, alert_id, arm, number_of_pass)
                return 200, {"status": "ok", "phase": phase, "deleted": len(todo)}
            todo = [i for i in todo if not self.done(db, i, number_of_pass)][:limit]
            for alert_id in todo:
                self.apply(db, alert_id, arm, number_of_pass)
            return 200, {"status": "ok", "phase": phase, "ids": todo, "rejected": []}

        yield http

    def done(self, db, alert_id, number_of_pass):
        return number_of_pass > 1

    @staticmethod
    def phase_of(alert_id, number_of_pass):
        name = alert_id.rsplit("-", 1)[0]
        if name in trial.DESK_GROUPS:
            return None
        expect = trial.GROUPS[name]["expect"]
        if expect is None:
            return "expire"
        if expect[number_of_pass - 1] == trial.GONE and (number_of_pass == 2 or expect[0] == trial.GONE):
            return "delete_info" if name == "delete_info" else "delete_old"
        if expect[0] == trial.SAME:
            return None
        return {"expired": "expire", "timeout": "unshelve" if name == "unshelve" else "unack"}[expect[0][1][0]]


class HousekeepingTrialTests(unittest.TestCase):
    def test_each_group_is_far_from_each_limit(self):
        for name, spec in trial.GROUPS.items():
            with self.subTest(group=name):
                margins = [m for m in [expiry_margin(spec)] + entry_margins(spec, "ack")
                           + entry_margins(spec, "shelve") + delete_margins(spec) if m is not None]
                self.assertTrue(all(abs(m) >= MARGIN for m in margins), margins)
                ages = [e["age"] for e in spec["history"]]
                self.assertEqual(ages, sorted(ages))  # newest first
                self.assertEqual(len(set(ages)), len(ages))  # the application orders entries by time
                self.assertEqual(spec["history"][0]["status"], spec["status"])

    def test_the_predictions_agree_with_the_conditions_of_the_selects(self):
        for name, spec in trial.GROUPS.items():
            expire = (expiry_margin(spec) or -1) > 0
            unack = any(m > 0 for m in entry_margins(spec, "ack"))
            unshelve = any(m > 0 for m in entry_margins(spec, "shelve"))
            deleted = any(m > 0 for m in delete_margins(spec))
            with self.subTest(group=name):
                if spec["expect"] is None:
                    self.assertTrue(expire or unack)
                elif spec["expect"][0] == trial.GONE:
                    self.assertTrue(deleted)
                elif spec["expect"][0] == trial.SAME:
                    self.assertFalse(expire or unack or unshelve or deleted)
                else:
                    self.assertFalse(deleted)
                    self.assertEqual([expire, unack, unshelve].count(True), 1)
                    self.assertEqual(spec["expect"][0][1], ("expired",) if expire else ("timeout",))
        twice = trial.GROUPS["due_twice"]
        self.assertGreater(expiry_margin(twice), 0)
        self.assertTrue(all(m > 0 for m in entry_margins(twice, "ack")))
        self.assertEqual(sorted(m > 0 for m in entry_margins(trial.GROUPS["two_ack_entries"], "ack")), [False, True])
        renewed = trial.GROUPS["renewed_ack"]["history"]
        self.assertEqual([(e["status"], e["type"]) for e in renewed[:2]], [("ack", "severity"), ("ack", "ack")])
        # Pass 2 deletes what pass 1 expired only in the group that is older than the threshold.
        self.assertLess(trial.GROUPS["expire"]["last_receive_age"] + MARGIN, trial.SETTINGS["DELETE_EXPIRED_AFTER"])
        self.assertGreater(trial.GROUPS["expire_then_delete"]["last_receive_age"],
                           trial.SETTINGS["DELETE_EXPIRED_AFTER"] + MARGIN)
        self.assertEqual(trial.GROUPS["expire_then_delete"]["expect"][1], trial.GONE)

    def test_the_fixture_has_one_insert_for_each_group_and_no_fixed_date(self):
        sql = trial.fixture_sql(50)
        self.assertEqual(sql.count("INSERT INTO alerts"), len(trial.GROUPS))
        self.assertEqual(sql.count("generate_series(1, 50)"), len(trial.GROUPS))
        self.assertNotRegex(sql, r"timestamp '\d{4}")
        self.assertIn("'hk-stay_timeout_null-' || i", sql)
        self.assertRegex(sql, r"'hk-stay_timeout_null', 'exceptionAlert',\s+\(NOW\(\) at time zone 'utc'\) - "
                              r"interval '1 second' \* 172800, NULL,")
        self.assertIn("'synthetic seed', 'ack', (NOW() at time zone 'utc') - interval '1 second' * 14400, "
                      "'seed', NULL)::history", sql)
        self.assertEqual(sql.count("ROW(id, 'HkEvent'"), sum(len(s["history"]) for s in trial.GROUPS.values()))

    def test_the_lab_route_has_the_conditions_of_the_product(self):
        compile(DRIVER, "housekeeping_driver.py", "exec")
        flat = " ".join(DRIVER.split())
        product = " ".join(BACKEND[BACKEND.index("def get_expired"):BACKEND.index("# SQL HELPERS")].split())
        for condition in (
            "WHERE status NOT IN ('expired') AND COALESCE(timeout, {timeout})!=0 AND (last_receive_time + "
            "INTERVAL '1 second' * timeout) < NOW() at time zone 'utc'",
            "FROM alerts a, UNNEST(history) h WHERE a.status='shelved' AND h.type='shelve' AND h.status='shelved' "
            "AND COALESCE(h.timeout, {timeout})!=0 AND (a.update_time + INTERVAL '1 second' * h.timeout) < "
            "NOW() at time zone 'utc'",
            "FROM alerts a, UNNEST(history) h WHERE a.status='ack' AND h.type='ack' AND h.status='ack' "
            "AND COALESCE(h.timeout, {timeout})!=0 AND (a.update_time + INTERVAL '1 second' * h.timeout) < "
            "NOW() at time zone 'utc'",
            "WHERE (status IN ('closed', 'expired') AND last_receive_time < (NOW() at time zone 'utc' - "
            "INTERVAL '%(expired_threshold)s seconds'))",
            "WHERE (severity=%(inform_severity)s AND last_receive_time < (NOW() at time zone 'utc' - "
            "INTERVAL '%(info_threshold)s seconds'))",
        ):
            self.assertIn(condition, product)  # The product still has the text that the lab route copies.
            mine = condition.replace("{timeout}", "%(default_timeout)s")
            mine = re.sub(r"INTERVAL '%\(\w+\)s seconds'\)\)", "INTERVAL '1 second' * %(threshold)s)", mine)
            mine = mine.replace("WHERE (", "WHERE ")
            self.assertIn(mine, flat)
        self.assertEqual(flat.count("FOR UPDATE SKIP LOCKED"), 2)
        self.assertEqual(flat.count("LIMIT %(limit)s"), 5)
        self.assertEqual(len(re.findall(r"id > %\(after\)s", flat)), 3)
        self.assertIn("@permission(Scope.admin_management)", DRIVER)

    def test_a_row_is_checked_against_the_predicted_outcome(self):
        seed = seed_rows(1)["unack-001"]
        after = copy.deepcopy(seed)
        Model.change(after, "open", "timeout")
        expect = trial.GROUPS["unack"]["expect"][0]
        self.assertEqual(trial.check_row(seed, after, expect), [])
        self.assertEqual(trial.check_row(seed, None, trial.GONE), [])
        self.assertEqual(trial.check_row(seed, after, trial.GONE), ["the alert is not deleted"])
        self.assertEqual(trial.check_row(seed, None, expect), ["the alert is deleted"])
        self.assertEqual(trial.check_row(seed, seed, trial.SAME), [])
        self.assertEqual(trial.check_row(seed, dict(seed, update_time=5), trial.SAME), ["column update_time is changed"])
        self.assertEqual(trial.check_row(seed, dict(after, timeout=600), expect), ["column timeout is changed"])
        twice = copy.deepcopy(after)
        Model.change(twice, "open", "timeout")
        self.assertRegex(trial.check_row(seed, twice, expect)[0], "new entries")
        wrong = copy.deepcopy(after)
        wrong["history"][0]["user"] = "other"
        self.assertRegex(trial.check_row(seed, wrong, expect)[0], "id, status or user")
        cut = copy.deepcopy(after)
        cut["history"][1]["timeout"] = 1
        self.assertEqual(trial.check_row(seed, cut, expect), ["the history of the seed is changed"])
        self.assertRegex(trial.check_row(seed, dict(after, status="ack"), expect)[0], "status ack, not open")

    def test_only_the_times_of_the_run_are_masked(self):
        seed = seed_rows(1)["unack-001"]
        after = copy.deepcopy(seed)
        Model.change(after, "open", "timeout")
        masked = trial.masked(after, seed)
        self.assertEqual(masked["update_time"], "<run>")
        self.assertEqual([e["update_time"] for e in masked["history"]], ["<run>"] + [e["update_time"] for e in seed["history"]])
        self.assertEqual(trial.masked(seed, seed), seed)
        self.assertIsNone(trial.masked(None, seed))
        later = copy.deepcopy(after)
        later["update_time"] = later["history"][0]["update_time"] = 9
        self.assertEqual(trial.differences({"unack-001": seed}, {"unack-001": after}, {"unack-001": later}, 1), [])
        later["history"][0]["timeout"] = 7
        found = trial.differences({"unack-001": seed}, {"unack-001": after}, {"unack-001": later}, 2)
        self.assertEqual([(d["pass"], d["group"], d["field"]) for d in found], [(2, "unack", "history")])
        found = trial.differences({"unack-001": seed}, {}, {"unack-001": later}, 1)
        self.assertEqual([(d["field"], d["route"], d["driver"]) for d in found], [("row", "gone", "present")])
        with self.assertRaisesRegex(RuntimeError, "not in the seed"):
            trial.differences({}, {"x": seed}, {}, 1)

    def test_the_lab_route_is_called_in_steps_until_each_phase_is_empty(self):
        calls = []
        work = {"delete_old": [3, 0], "delete_info": [0], "expire": [["a", "b"], ["c"], []],
                "unshelve": [[]], "unack": [["k"], []]}

        def http(path):
            query = {k: v[0] for k, v in parse_qs(urlsplit(path).query, keep_blank_values=True).items()}
            calls.append((query["phase"], query["after"], query["limit"]))
            step = work[query["phase"]].pop(0)
            body = {"deleted": step} if isinstance(step, int) else {"ids": step, "rejected": ["no"] if step == ["c"] else []}
            return 200, dict(body, status="ok", phase=query["phase"])

        facts = trial.driver_pass(http, 3)
        self.assertEqual(calls, [("delete_old", "", "3"), ("delete_old", "", "3"), ("delete_info", "", "3"),
                                 ("expire", "", "3"), ("expire", "b", "3"), ("expire", "c", "3"),
                                 ("unshelve", "", "3"), ("unack", "", "3"), ("unack", "k", "3")])
        self.assertEqual(facts["requests"], 9)
        self.assertEqual(facts["phases"]["expire"], {"alerts": 3, "rejected": 1})
        self.assertEqual(facts["phases"]["delete_old"], {"alerts": 3, "rejected": 0})
        for answer, problem in (
            ((200, {"status": "ok", "phase": "delete_old", "deleted": 4}), "more than 3"),
            ((200, {"status": "ok", "phase": "expire", "deleted": 0}), "another phase than delete_old"),
        ):
            with self.assertRaisesRegex(RuntimeError, problem):
                trial.driver_pass(lambda path: answer, 3)
        def stuck(path):
            phase = parse_qs(urlsplit(path).query)["phase"][0]
            body = {"deleted": 0} if phase.startswith("delete") else {"ids": ["a"], "rejected": []}
            return 200, dict(body, status="ok", phase=phase)

        with self.assertRaisesRegex(RuntimeError, "did not go forward"):
            trial.driver_pass(stuck, 3)
        with unittest.mock.patch.object(trial, "MAX_STEPS", 4), self.assertRaisesRegex(RuntimeError, "did not end"):
            trial.driver_pass(lambda path: (200, {"status": "ok", "phase": "delete_old", "deleted": 1}), 3)

    def test_the_real_route_must_answer_ok(self):
        facts = trial.route_pass(lambda path: (200, {"status": "ok", "expired": [1, 2], "unshelve": [], "unack": [3]}))
        self.assertEqual((facts["requests"], facts["listed"]), (1, {"expired": 2, "unshelve": 0, "unack": 1}))
        facts = trial.route_pass(lambda path: (500, {"status": "error", "message": "boom " * 100}))
        self.assertEqual((facts["requests"], facts["failed"]["http_status"], len(facts["failed"]["message"])),
                         (1, 500, 200))
        self.assertNotIn("listed", facts)

    def test_a_refused_request_is_a_result_and_the_rows_are_still_checked(self):
        model = Model(rows=2, refuse=("hk_route", 1))
        report = trial.run_housekeeping_trial(model.sql, model.clone, model.drop, model.serve, rows=2, batch=20)
        self.assertEqual(report["passes"]["route"][0]["failed"], {"http_status": 500, "message": "stopped"})
        self.assertNotIn("failed", report["passes"]["route"][1])
        self.assertEqual(report["verdict"]["each_pass_completed"], False)
        self.assertEqual(report["verdict"]["predictions_hold"], False)
        failed = {(f["arm"], f["pass"]) for f in report["prediction_failures"]}
        self.assertIn(("route", 1), failed)  # The rows of the refused pass are checked as it left them.
        self.assertEqual({arm for arm, _ in failed}, {"route"})
        self.assertEqual(len(report["recorded"]["due_twice"]["due_twice-001"]["route"]), 2)
        model = Model(rows=2, refuse=("hk_driver", 2))
        report = trial.run_housekeeping_trial(model.sql, model.clone, model.drop, model.serve, rows=2, batch=20)
        failed = report["passes"]["driver"][1]["failed"]
        self.assertEqual(failed, {"http_status": 500, "message": "stopped", "phase": "delete_old"})
        self.assertEqual(report["passes"]["driver"][1]["requests"], 1)

    def test_the_cause_of_a_failed_start_is_named_without_the_log_text(self):
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".log") as log:
            log.write("Traceback\n  File x\nModuleNotFoundError: No module named 'secret-value'\n"
                      "psycopg2.OperationalError: key=abc\nRuntimeError: Wrong application source\n")
            log.flush()
            self.assertEqual(trial.log_errors(log.name),
                             ["ModuleNotFoundError", "RuntimeError", "psycopg2.OperationalError"])

    def test_two_passes_of_each_arm_are_checked_and_compared(self):
        model = Model(rows=3)
        report = trial.run_housekeeping_trial(model.sql, model.clone, model.drop, model.serve, rows=3, batch=2)
        self.assertEqual(report["prediction_failures"], [])
        self.assertEqual(report["verdict"], {"each_pass_completed": True, "predictions_hold": True,
                                             "arms_equal_in_predicted_groups": True})
        self.assertEqual(len(report["lab_route_differences"]), 4)
        self.assertEqual(model.dropped, ["hk_route", "hk_driver"])
        self.assertEqual([len(report["passes"][arm]) for arm in trial.ARMS], [2, 2])
        self.assertEqual(report["passes"]["route"][0]["requests"], 1)
        self.assertEqual(report["passes"]["driver"][0]["wal_bytes"], 1000)
        first = report["passes"]["driver"][0]["phases"]
        self.assertEqual(first["delete_old"]["alerts"], 3)
        self.assertEqual(first["delete_info"]["alerts"], 3)
        self.assertEqual(first["unshelve"]["alerts"], 3)
        self.assertEqual(first["unack"]["alerts"], 3)
        self.assertEqual(report["passes"]["driver"][1]["phases"]["delete_old"]["alerts"], 3)
        recorded = [name for name, spec in trial.GROUPS.items() if spec["expect"] is None]
        self.assertEqual(sorted(report["recorded"]), sorted(recorded))
        # The model changes the groups without a prediction in pass 2 only through the real route.
        differ = {name for name, count in report["arm_differences_by_group"].items() if count}
        self.assertEqual(differ, set(recorded))
        self.assertEqual({d["pass"] for d in report["arm_differences"]}, {2})
        one = report["recorded"]["due_twice"]["due_twice-001"]
        self.assertEqual([len(one[arm]) for arm in trial.ARMS], [2, 2])
        self.assertEqual(one["route"][1]["history"][0]["update_time"], "<run>")
        json.dumps(report)

    def test_another_outcome_in_a_predicted_group_is_reported_and_not_hidden(self):
        model = Model(rows=2, wrong=("driver", "unack"))
        report = trial.run_housekeeping_trial(model.sql, model.clone, model.drop, model.serve, rows=2, batch=20)
        self.assertEqual(report["verdict"], {"each_pass_completed": True, "predictions_hold": False,
                                             "arms_equal_in_predicted_groups": False})
        self.assertEqual({(f["arm"], f["group"]) for f in report["prediction_failures"]}, {("driver", "unack")})
        self.assertEqual({f["pass"] for f in report["prediction_failures"]}, {1, 2})

    def test_a_failure_drops_the_clone_and_a_wrong_seed_stops_the_trial(self):
        model = Model(rows=2, steps_over=True)
        with self.assertRaisesRegex(RuntimeError, "more than 1"):
            trial.run_housekeeping_trial(model.sql, model.clone, model.drop, model.serve, rows=2, batch=1)
        self.assertEqual(model.dropped, ["hk_route", "hk_driver"])
        model = Model(rows=2)
        with self.assertRaisesRegex(RuntimeError, "does not have 3 alerts in each group"):
            trial.run_housekeeping_trial(model.sql, model.clone, model.drop, model.serve, rows=3, batch=1)

    # The desk mode

    def test_the_desk_and_the_other_tenant_have_their_own_quiet_alerts(self):
        sql = trial.desk_fixture_sql(2000)
        self.assertEqual(sql.count("INSERT INTO alerts"), 2)
        self.assertIn("generate_series(1, 2000)", sql)
        self.assertIn(f"generate_series(1, {trial.CONTROL_ROWS})", sql)
        self.assertRegex(sql, r"'desk', 0, false")
        self.assertRegex(sql, r"'other', 0, false")
        self.assertNotIn("CASE WHEN i % 2", sql)
        quiet = trial.QUIET
        self.assertEqual((quiet["status"], quiet["expect"]), ("open", (trial.SAME, trial.SAME)))
        self.assertLessEqual(expiry_margin(quiet), -MARGIN)
        self.assertEqual(delete_margins(quiet), [])
        self.assertNotIn("desk", trial.GROUPS)

    def test_an_offer_that_passes_while_a_request_is_in_flight_is_missed(self):
        now = [0.0]
        durations = iter([0.004, 0.035, 0.004, 0.004])  # Two offers pass during the second request.

        def desk(method, path, payload=None):
            if method == "PUT":
                now[0] += next(durations)
                return 200, {"status": "ok"}
            return 200, {"alert": {"id": path.split("/")[2], "customer": trial.DESK_CUSTOMER, "status": "ack"}}

        def pause(seconds):
            now[0] += seconds

        ids = ["d", "c", "b", "a"]
        load = trial.desk_loop(desk, ids, lambda: now[0], pause, lambda: now[0] >= 0.055, 0.01)
        self.assertEqual([round(o["due"], 3) for o in load["offers"]], [0.0, 0.01, 0.02, 0.03, 0.04, 0.05])
        self.assertEqual([o["taken"] for o in load["offers"]], [True, True, False, False, True, True])
        self.assertEqual([x["id"] for x in load["samples"]], ["a", "b", "c", "d"])
        self.assertEqual([round(x["start"], 3) for x in load["samples"]], [0.0, 0.01, 0.045, 0.05])
        self.assertTrue(all(x["admitted"] and x["confirmed"] for x in load["samples"]))
        self.assertFalse(load["exhausted"])
        now[0], durations = 0.0, iter([0.004] * 9)
        load = trial.desk_loop(desk, ["a"], lambda: now[0], pause, lambda: now[0] >= 0.055, 0.01)
        self.assertEqual((len(load["samples"]), load["exhausted"]), (1, True))

    def test_a_desk_request_without_an_answer_is_a_counted_result(self):
        def refused(method, path, payload=None):
            raise OSError("timed out")

        sample = trial.desk_once(refused, "a", lambda: 1.0)
        self.assertEqual((sample["ack_status"], sample["admitted"], sample["confirmed"]), (None, False, False))
        good = {"id": "a", "customer": trial.DESK_CUSTOMER, "status": "ack"}
        for change, confirmed in (({}, True), ({"status": "open"}, False), ({"id": "b"}, False),
                                  ({"customer": trial.CONTROL_CUSTOMER}, False), ({"customer": None}, False)):
            answers = iter([(200, {"status": "ok"}), (200, {"alert": dict(good, **change)})])
            sample = trial.desk_once(lambda *a: next(answers), "a", lambda: 1.0)
            self.assertEqual((sample["admitted"], sample["read_status"], sample["confirmed"]),
                             (True, 200, confirmed), change)
        answers = iter([(200, {"status": "ok"}), (200, {"alert": {"status": "ack"}})])  # no id, no customer
        self.assertFalse(trial.desk_once(lambda *a: next(answers), "a", lambda: 1.0)["confirmed"])
        sample = trial.desk_once(lambda *a: (404, {"status": "error"}), "a", lambda: 1.0)
        self.assertEqual((sample["ack_status"], sample["admitted"], sample["read_status"]), (404, False, None))

    def test_a_request_counts_only_when_it_is_fully_inside_an_interval(self):
        def sample(start, end, ok=True):
            return {"id": str(start), "start": start, "middle": start + (end - start) / 2, "end": end,
                    "admitted": ok, "confirmed": ok}

        inside = [sample(10 + i * 0.1, 10.05 + i * 0.1) for i in range(20)]
        load = {"offers": [{"due": 9.99, "taken": True}, {"due": 10.0, "taken": True}, {"due": 11.0, "taken": False},
                           {"due": 12.0, "taken": True}],
                "samples": [sample(9.98, 10.02)] + inside + [sample(11.99, 12.01), sample(11.5, 11.6, ok=False)]}
        watched = [(9.0, 9.0), (10.5, 0.2), (11.5, 0.75), (12.5, 8.0)]
        facts = trial.interval_facts(load, watched, (10.0, 12.0), steps=[(10.0, 10.12), (11.55, 11.7)])
        self.assertEqual((facts["offers"], facts["missed_offers"]), (2, 1))
        self.assertEqual((facts["requests"], facts["admitted"], facts["readbacks"], facts["failed"]), (21, 20, 20, 1))
        self.assertEqual(facts["ack_and_read_ms"]["n"], 20)
        self.assertAlmostEqual(facts["ack_and_read_ms"]["p95_ms"], 50.0, places=3)
        self.assertEqual((facts["longest_open_transaction_ms"], facts["transaction_reads"]), (750.0, 2))
        self.assertEqual(facts["requests_that_overlap_a_step"], 4)
        self.assertEqual(facts["seconds"], 2.0)
        few = trial.interval_facts({"offers": [], "samples": inside[:19]}, [], (10.0, 12.0))
        self.assertEqual(sorted(few["ack_ms"]), ["n", "p50_ms"])  # no p95 below 20 requests
        self.assertIsNone(few["longest_open_transaction_ms"])
        self.assertNotIn("requests_that_overlap_a_step", few)
        self.assertEqual(trial.distribution([]), {"n": 0})

    def test_each_request_outside_the_intervals_has_one_class_and_its_failure_is_counted(self):
        def sample(start, end, admitted=True, confirmed=True, read=200):
            return {"start": start, "middle": start, "end": end, "admitted": admitted,
                    "confirmed": admitted and confirmed,
                    "read_status": read if admitted else None}

        limits = (10.0, 20.0, 30.0, 40.0)
        samples = [
            sample(9.0, 9.5), sample(9.6, 10.0, confirmed=False, read=None), sample(9.1, 9.2, admitted=False),
            sample(9.9, 10.1), sample(19.9, 20.1, confirmed=False), sample(29.9, 30.1, admitted=False),
            sample(39.9, 40.1, confirmed=False, read=None), sample(9.0, 41.0),
            sample(40.0, 40.2, confirmed=False), sample(40.5, 40.6),
            sample(10.0, 10.5), sample(19.5, 20.0), sample(20.0, 30.0), sample(30.0, 30.1, confirmed=False),
        ]
        self.assertEqual([trial.placement(x, limits) for x in samples],
                         ["warm_up"] * 3 + ["across"] * 5 + ["after"] * 2 + ["interval"] * 4)
        facts = trial.outside_facts(samples, limits)
        self.assertEqual(facts["in_the_warm_up"], {"requests": 3, "ack_not_admitted": 1,
                                                   "readback_without_answer": 1, "readback_with_another_answer": 0})
        self.assertEqual(facts["across_a_limit"], {"requests": 5, "ack_not_admitted": 1,
                                                   "readback_without_answer": 1, "readback_with_another_answer": 1})
        self.assertEqual(facts["after_the_last_interval"], {"requests": 2, "ack_not_admitted": 0,
                                                            "readback_without_answer": 0,
                                                            "readback_with_another_answer": 1})
        inside = sum(trial.interval_facts({"offers": [], "samples": samples}, [], span)["requests"]
                     for span in zip(limits, limits[1:]))
        self.assertEqual(inside + sum(f["requests"] for f in facts.values()), len(samples))

    def test_a_transaction_read_at_a_limit_is_in_one_interval_only(self):
        limits = (10.0, 20.0, 30.0, 40.0)
        watched = [(10.0, 0.1), (20.0, 0.2), (30.0, 0.3), (40.0, 0.9)]
        facts = [trial.interval_facts({"offers": [], "samples": []}, watched, span)
                 for span in zip(limits, limits[1:])]
        self.assertEqual([f["transaction_reads"] for f in facts], [1, 1, 1])
        self.assertEqual([f["longest_open_transaction_ms"] for f in facts], [100.0, 200.0, 300.0])

    def test_no_transaction_read_gives_no_value_and_not_zero(self):
        self.assertIsNone(trial.largest([]))
        self.assertIsNone(trial.largest([None, None]))
        self.assertEqual(trial.largest([0.0]), 0.0)
        self.assertEqual(trial.largest([None, 0.0]), 0.0)
        self.assertEqual(trial.largest([None, 5.87, None, 1.0]), 5.87)
        # In the report of a run: a sampler with no read in the pass gives null in the summary.
        model = Model(rows=2, desk=400, control=3, slow=0.3)
        real = trial.interval_facts

        def without_reads(load, watched, span, steps=None):
            return real(load, [] if steps is not None else watched, span, steps)

        with unittest.mock.patch.object(trial, "IDLE_MISS_LIMIT", 1.0), \
                unittest.mock.patch.object(trial, "interval_facts", without_reads):
            report = self.run_desk(model, idle_seconds=0.15)
        self.assertEqual(report["gates"], dict.fromkeys(report["gates"], True))
        for arm in trial.ARMS:
            self.assertIsNone(report["summary"][arm]["pass"]["longest_open_transaction_ms"])
            self.assertEqual(report["summary"][arm]["pass"]["transaction_reads"], 0)
            self.assertIsNotNone(report["summary"][arm]["idle_before"]["longest_open_transaction_ms"])
            self.assertGreater(report["summary"][arm]["idle_before"]["transaction_reads"], 0)

    def test_a_request_at_a_limit_is_in_one_class_only(self):
        def sample(start, end):
            return {"start": start, "middle": start, "end": end, "admitted": True, "confirmed": True,
                    "read_status": 200}

        limits = (10.0, 20.0, 30.0, 40.0)
        spans = list(zip(limits, limits[1:]))
        cases = [
            (sample(10.0, 10.0), 0), (sample(20.0, 20.0), 1), (sample(30.0, 30.0), 2),  # no duration: next span
            (sample(40.0, 40.0), "after"),
            (sample(19.5, 20.0), 0), (sample(29.5, 30.0), 1), (sample(39.5, 40.0), 2),  # ends at a limit
            (sample(9.5, 10.0), "warm_up"), (sample(10.0, 20.0), 0), (sample(20.0, 30.0), 1),
            (sample(19.9, 20.1), "across"), (sample(39.9, 40.1), "across"), (sample(9.9, 10.1), "across"),
        ]
        samples = [x for x, _ in cases]
        for x, where in cases:
            homes = [i for i, span in enumerate(spans) if trial.inside(x, *span)]
            self.assertEqual(homes, [where] if isinstance(where, int) else [], x)
            self.assertEqual(trial.placement(x, limits), "interval" if isinstance(where, int) else where, x)
        counted = [trial.interval_facts({"offers": [], "samples": samples}, [], span)["requests"] for span in spans]
        self.assertEqual(counted, [3, 3, 2])
        outside = trial.outside_facts(samples, limits)
        self.assertEqual([outside[n]["requests"] for n in ("in_the_warm_up", "across_a_limit",
                                                           "after_the_last_interval")], [1, 3, 1])
        self.assertEqual(sum(counted) + sum(f["requests"] for f in outside.values()), len(samples))

    def test_the_table_must_agree_with_what_the_desk_was_told(self):
        seed = seed_rows(1, desk=3, control=1)
        state = copy.deepcopy(seed)
        Model.change(state["desk-001"], "ack", "ack", trial.DESK_LOGIN, trial.DESK_TEXT + "desk-001")
        admitted = {"id": "desk-001", "admitted": True}
        self.assertEqual(trial.check_desk(seed, state, [admitted]), ([], 0))
        self.assertEqual(trial.check_desk(seed, state, [dict(admitted, admitted=False)]), ([], 1))
        self.assertEqual(trial.check_desk(seed, seed, [dict(admitted, admitted=False)]), ([], 1))

        def problems(changed, samples=(admitted,)):
            return [p["problem"] for p in trial.check_desk(seed, changed, list(samples))[0]]

        self.assertEqual(problems(seed), ["an admitted ACK is not one entry of the desk"])
        self.assertEqual(problems(state, ()), ["an alert that the desk did not take is changed"])
        for field, value in (("user", trial.LOGIN), ("text", "other"), ("type", "status")):
            wrong = copy.deepcopy(state)
            wrong["desk-001"]["history"][0][field] = value
            self.assertEqual(problems(wrong), ["an admitted ACK is not one entry of the desk"])
        twice = copy.deepcopy(state)
        Model.change(twice["desk-001"], "ack", "ack", trial.DESK_LOGIN, trial.DESK_TEXT + "desk-001")
        self.assertEqual(problems(twice), ["an admitted ACK is not one entry of the desk"])
        moved = copy.deepcopy(state)
        moved["desk-001"]["timeout"] = 5
        self.assertEqual(problems(moved), ["an admitted ACK is not one entry of the desk"])
        other = copy.deepcopy(state)
        other["control-001"]["status"] = "ack"
        self.assertEqual(problems(other), ["an alert of the other tenant is changed"])
        leak = copy.deepcopy(state)
        leak["expire-001"]["history"][0]["text"] = trial.DESK_TEXT + "desk-001"
        self.assertEqual(problems(leak), ["the desk's text is in an alert outside the desk"])
        gone = copy.deepcopy(state)
        del gone["desk-002"]
        self.assertEqual(problems(gone), ["an alert that the desk did not take is changed"])
        half = copy.deepcopy(state)
        half["desk-001"]["status"] = "open"
        self.assertEqual(problems(half, (dict(admitted, admitted=False),)), ["a failed ACK left another state"])

    def run_desk(self, model, **changes):
        options = dict(rows=2, batch=20, repetitions=2, idle_seconds=0.05, interval=0.005)
        options.update(changes)
        return trial.run_desk_trial(model.sql, model.clone, model.drop, model.serve_desk, model.sampler, **options)

    def test_the_desk_works_during_the_first_pass_and_each_gate_is_reported(self):
        model = Model(rows=2, desk=400, control=3, slow=0.3)
        with unittest.mock.patch.object(trial, "IDLE_MISS_LIMIT", 1.0):
            report = self.run_desk(model, idle_seconds=0.15)
        self.assertEqual(model.dropped, ["hk_route_0", "hk_driver_0", "hk_driver_1", "hk_route_1"])
        self.assertEqual([(c["arm"], c["repetition"]) for c in report["clones"]],
                         [("route", 0), ("driver", 0), ("driver", 1), ("route", 1)])
        self.assertEqual(report["gates"], dict.fromkeys(report["gates"], True), report["gates"])
        self.assertEqual(len(report["gates"]), 10)
        self.assertEqual((report["desk_alerts"], report["other_tenant_alerts"]), (400, 3))
        self.assertEqual(report["prediction_failures"], [])
        self.assertEqual(report["desk_problems"], [])
        self.assertEqual({(i["other_tenant_read"], i["own_read"]) for i in report["isolation"]}, {(404, 200)})
        first = report["clones"][0]
        self.assertEqual(sorted(first["desk"]["intervals"]), ["idle_after", "idle_before", "pass"])
        self.assertGreaterEqual(first["desk"]["intervals"]["pass"]["readbacks"], trial.MIN_SAMPLES)
        self.assertEqual(first["desk"]["intervals"]["pass"]["longest_open_transaction_ms"], 250.0)
        self.assertEqual(first["desk"]["intervals"]["pass"]["requests_that_overlap_a_step"],
                         first["desk"]["intervals"]["pass"]["requests"])
        self.assertNotIn("requests_that_overlap_a_step", first["desk"]["intervals"]["idle_before"])
        for clone in report["clones"]:
            desk = clone["desk"]
            self.assertEqual(desk["requests"], desk["requests_in_the_intervals"] + desk["requests_in_the_warm_up"]
                             + desk["requests_across_a_limit"] + desk["requests_after_the_last_interval"])
            self.assertGreater(desk["requests_in_the_warm_up"], 0)
            self.assertEqual(desk["readbacks_failed"], 0)
            self.assertEqual(sum(v for f in desk["outside_the_intervals"].values() for k, v in f.items()
                                 if k != "requests"), 0)
        self.assertIn("wal_bytes_with_desk", first["passes"][0])
        self.assertEqual(sorted(report["summary"]), ["driver", "route"])
        self.assertIsNotNone(report["summary"]["route"]["pass"]["ack_and_read_p95_ms"])
        # The model's arms differ in the recorded groups in pass 2; the count of each outcome is kept.
        twice = report["recorded_outcomes"]["due_twice"]
        self.assertEqual([[o["alerts"] for o in twice[arm]] for arm in trial.ARMS], [[4], [4]])
        self.assertNotEqual(twice["route"][0]["after_pass_1_and_2"], twice["driver"][0]["after_pass_1_and_2"])
        self.assertEqual(len(twice["route"][0]["example"]), 2)
        self.assertEqual(report["arm_differences_in_predicted_groups"], [])
        self.assertGreater(report["arm_differences_by_group"]["due_twice"], 0)
        json.dumps(report)

    def test_a_failed_readback_in_the_warm_up_alone_makes_the_gate_false(self):
        model = Model(rows=2, desk=400, control=3, slow=0.3, another={"id": "desk-000"}, only_first=True)
        with unittest.mock.patch.object(trial, "IDLE_MISS_LIMIT", 1.0):
            report = self.run_desk(model, idle_seconds=0.15)
        for clone in report["clones"]:
            desk = clone["desk"]
            self.assertEqual([i["failed"] for i in desk["intervals"].values()], [0, 0, 0])
            self.assertEqual(desk["readbacks_failed"], 1)
            self.assertEqual(desk["outside_the_intervals"]["in_the_warm_up"]["readback_with_another_answer"], 1)
            self.assertEqual(clone["desk_requests_without_answer"], 0)
        gates = dict(report["gates"])
        self.assertFalse(gates.pop("each_desk_request_answered"))
        self.assertEqual(gates, dict.fromkeys(gates, True))
        self.assertEqual(report["summary"], {})

    def test_a_short_pass_gives_no_latency_statement(self):
        report = self.run_desk(Model(rows=2, desk=400, control=3))
        self.assertFalse(report["gates"]["enough_requests_in_each_interval"])
        self.assertTrue(report["gates"]["predictions_hold"])
        self.assertEqual(report["summary"], {})

    def test_each_fault_of_the_desk_run_makes_its_gate_false(self):
        report = self.run_desk(Model(rows=2, desk=5, control=3))
        self.assertFalse(report["gates"]["desk_alerts_enough"])
        report = self.run_desk(Model(rows=2, desk=400, control=3, leak=True))
        self.assertFalse(report["gates"]["desk_alerts_correct"])
        self.assertIn("the desk's text is in an alert outside the desk", {p["problem"] for p in report["desk_problems"]})
        self.assertIn("an alert of the other tenant is changed", {p["problem"] for p in report["desk_problems"]})
        report = self.run_desk(Model(rows=2, desk=400, control=3, refuse="desk"))
        self.assertFalse(report["gates"]["each_desk_request_answered"])
        self.assertTrue(report["gates"]["desk_alerts_correct"])
        self.assertGreater(report["clones"][0]["desk_requests_without_answer"], 0)
        for another in ({"id": "desk-000"}, {"customer": trial.CONTROL_CUSTOMER}):
            report = self.run_desk(Model(rows=2, desk=400, control=3, another=another))
            self.assertFalse(report["gates"]["each_desk_request_answered"])
            self.assertTrue(report["gates"]["desk_alerts_correct"])  # The table is correct; the answer is not.
            desk = report["clones"][0]["desk"]
            self.assertEqual(desk["readbacks_failed"], desk["requests"])
            self.assertEqual(report["clones"][0]["desk_requests_without_answer"], 0)
            outside = desk["outside_the_intervals"]
            self.assertEqual(outside["in_the_warm_up"]["readback_with_another_answer"],
                             outside["in_the_warm_up"]["requests"])
            self.assertEqual(report["summary"], {})
        report = self.run_desk(Model(rows=2, desk=400, control=3, refuse=("hk_route_0", 1)))
        self.assertFalse(report["gates"]["each_pass_completed"])
        self.assertFalse(report["gates"]["predictions_hold"])
        report = self.run_desk(Model(rows=2, desk=400, control=3, wrong=("driver", "unack")))
        self.assertFalse(report["gates"]["predictions_hold"])
        self.assertFalse(report["gates"]["arms_equal_in_predicted_groups"])
        self.assertEqual({d["group"] for d in report["arm_differences_in_predicted_groups"]}, {"unack"})
        self.assertEqual(report["summary"], {})
        with self.assertRaisesRegex(RuntimeError, "no alerts for the desk"):
            self.run_desk(Model(rows=2, desk=0, control=3))
        with self.assertRaisesRegex(RuntimeError, "does not have 3 alerts in each group"):
            self.run_desk(Model(rows=2, desk=400, control=3), rows=3)

    def test_an_error_in_the_pass_stops_the_desk_and_drops_the_clone(self):
        model = Model(rows=2, desk=400, control=3, steps_over=True)
        with self.assertRaisesRegex(RuntimeError, "more than 1"):
            self.run_desk(model, batch=1)
        self.assertEqual(model.dropped, ["hk_route_0", "hk_driver_0"])

    def test_the_lab_needs_the_disposable_flag(self):
        with unittest.mock.patch("sys.argv", ["housekeeping_trial.py"]), unittest.mock.patch("sys.stderr"), \
                self.assertRaises(SystemExit):
            trial.main()


PLUGIN = ROOT / "bench" / "housekeeping_plugin.py"
STOP_MESSAGE = "Error while running action plugin 'lab_cases': lab plugin: error before the change"


def load_plugin():
    """The lab plugin with two small stand-ins for the modules of the application."""
    class RejectException(Exception):
        pass

    class PluginBase:
        def __init__(self, name=None):
            self.name = name

    exceptions = types.ModuleType("alerta.exceptions")
    exceptions.RejectException = RejectException
    plugins = types.ModuleType("alerta.plugins")
    plugins.PluginBase = PluginBase
    with unittest.mock.patch.dict(sys.modules, {"alerta.exceptions": exceptions, "alerta.plugins": plugins}):
        spec = importlib.util.spec_from_file_location("lab_housekeeping_plugin", PLUGIN)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module, RejectException


def interleaved(seed):
    """Give each alert of stop_unshelve an id just after the alert of 'unshelve' with its number,
    so that the unshelve list has alerts before and after the first alert that stops."""
    out = {}
    for alert_id, row in seed.items():
        if row["origin"] == "hk-stop_unshelve":
            alert_id = "unshelve-" + alert_id.rsplit("-", 1)[1] + "5"
            row = dict(row, id=alert_id, history=[dict(e, id=alert_id) for e in row["history"]])
        out[alert_id] = row
    return out


class PluginModel(Model):
    """The two arms with the lab plugin. The test states the outcome of each alert itself, and
    the model answers each request as the application does for the case."""

    def __init__(self, case, rows=3, route_ok=False, driver_goes_on=False, interleave=True):
        super().__init__(rows=0)
        self.case, self.rows, self.route_ok, self.driver_goes_on = case, rows, route_ok, driver_goes_on
        seed = seed_rows(rows, case=case)
        self.dbs = {"seed": interleaved(seed) if case == "stop" and interleave else seed}
        groups = trial.groups_for(case)
        stops = sorted(i for i, row in self.dbs["seed"].items() if row["origin"] == "hk-stop_unshelve")
        self.expect = {}
        for alert_id, row in self.dbs["seed"].items():
            name = self.group(alert_id)
            expect = groups[name]["expect"]
            if case == "stop" and (name == "unack" or (name == "unshelve" and alert_id > stops[0])):
                expect = (trial.SAME, trial.SAME)
            self.expect[alert_id] = expect

    def group(self, alert_id):
        return self.dbs["seed"][alert_id]["origin"][len("hk-"):]

    def apply(self, db, alert_id, arm, number_of_pass):
        row = self.dbs[db].get(alert_id)
        expect = self.expect[alert_id]
        if expect is None:
            if row is not None and (arm == "route" or number_of_pass == 1):
                self.change(row, "expired", "expired")
            return
        outcome = expect[number_of_pass - 1]
        if outcome == trial.GONE:
            self.dbs[db].pop(alert_id, None)
        elif row is not None and number_of_pass == 1 and outcome[1]:
            self.change(row, outcome[0], outcome[1][0])

    def phase_of(self, alert_id, number_of_pass):
        """The phase in which the alert is due, from its group and from what pass 1 did."""
        name, expect = self.group(alert_id), self.expect[alert_id]
        first = number_of_pass == 1
        if name in ("delete_old", "delete_info"):
            return name
        if name == "expire_then_delete":
            return "expire" if first else "delete_old"
        if name in ("expire", "reject_after") or expect is None:
            return "expire" if first else None
        if name == "reject_before":
            return "expire"
        if name == "stop_unshelve":
            return "unshelve"
        if name in ("unshelve", "unack") and (first or expect[0] == trial.SAME):
            return name
        return None

    @contextmanager
    def serve(self, db):
        arm = db.split("_")[1]

        def http(path):
            self.requests.append((db, path))
            url = urlsplit(path)
            number_of_pass = self.passes.get(db, 1)
            if url.path == "/management/housekeeping":
                for alert_id in sorted(self.dbs[db]):
                    self.apply(db, alert_id, arm, number_of_pass)
                if self.route_ok:
                    return 200, {"status": "ok", "expired": [], "unshelve": [], "unack": [], "count": 0}
                if self.case == "reject":
                    rejected = self.rows * (2 if number_of_pass == 1 else 1)
                    return 500, {"status": "error", "message": trial.HOUSEKEEPING_FAILED,
                                 "errors": ["rejected"] * rejected}
                return 500, {"status": "error", "message": STOP_MESSAGE, "errors": None}
            query = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
            phase, limit, after = query["phase"], int(query["limit"]), query["after"]
            due = [i for i in sorted(self.dbs["seed"]) if self.phase_of(i, number_of_pass) == phase and i > after]
            if phase.startswith("delete"):
                todo = [i for i in due if i in self.dbs[db]][:limit]
                for alert_id in todo:
                    self.apply(db, alert_id, arm, number_of_pass)
                return 200, {"status": "ok", "phase": phase, "deleted": len(todo)}
            todo = due[:limit]
            for alert_id in todo:
                if self.group(alert_id) == "stop_unshelve":
                    if not self.driver_goes_on:
                        return 500, {"status": "error", "message": STOP_MESSAGE, "errors": None}
                    continue
                if self.driver_goes_on and number_of_pass == 1 and self.expect[alert_id] == (trial.SAME, trial.SAME):
                    self.change(self.dbs[db][alert_id], "open", "timeout")  # A lab route that does not stop
                    continue
                self.apply(db, alert_id, arm, number_of_pass)
            rejected = [i for i in todo if self.group(i) in ("reject_before", "reject_after")]
            return 200, {"status": "ok", "phase": phase, "ids": todo, "rejected": ["rejected"] * len(rejected)}

        yield http


class PluginCaseTests(unittest.TestCase):
    def run_case(self, model, batch=2):
        return trial.run_housekeeping_trial(model.sql, model.clone, model.drop, model.serve, rows=model.rows,
                                            batch=batch, case=model.case)

    def test_the_plugin_acts_only_for_its_groups_and_the_housekeeping_actions(self):
        module, reject = load_plugin()
        plugin = module.LabCases()
        self.assertEqual(plugin.name, "lab_cases")
        self.assertEqual({module.REJECT_BEFORE_TEXT, module.REJECT_AFTER_TEXT, module.STOP_TEXT},
                         set(trial.PLUGIN_TEXTS.values()))
        self.assertEqual(module.REJECT_BEFORE_TEXT, trial.PLUGIN_TEXTS["reject_before"])
        self.assertEqual(module.REJECT_AFTER_TEXT, trial.PLUGIN_TEXTS["reject_after"])
        self.assertEqual(module.STOP_TEXT, trial.PLUGIN_TEXTS["stop"])
        self.assertEqual({module.REJECT_BEFORE, module.REJECT_AFTER, module.STOP},
                         {"hk-" + name for groups in trial.CASE_GROUPS.values() for name in groups})
        alert = types.SimpleNamespace
        for action in ("expired", "timeout"):
            with self.assertRaisesRegex(reject, "before the change"):
                plugin.take_action(alert(origin="hk-reject_before"), action, "")
            self.assertIsNone(plugin.post_action(alert(origin="hk-reject_before"), action, ""))
            self.assertIsNone(plugin.take_action(alert(origin="hk-reject_after"), action, ""))
            with self.assertRaisesRegex(reject, "after the change"):
                plugin.post_action(alert(origin="hk-reject_after"), action, "")
            with self.assertRaises(RuntimeError) as stopped:
                plugin.take_action(alert(origin="hk-stop_unshelve"), action, "")
            self.assertNotIsInstance(stopped.exception, reject)
            self.assertIsNone(plugin.post_action(alert(origin="hk-stop_unshelve"), action, ""))
        for origin in ("hk-reject_before", "hk-reject_after", "hk-stop_unshelve", "hk-expire"):
            for action in ("ack", "close", "shelve", "unack"):
                self.assertIsNone(plugin.take_action(alert(origin=origin), action, ""))
                self.assertIsNone(plugin.post_action(alert(origin=origin), action, ""))
            self.assertIsNone(plugin.take_action(alert(origin="hk-expire"), "expired", ""))
        self.assertIs(plugin.pre_receive(alert(origin="hk-reject_before")).__class__, alert)
        self.assertIsNone(plugin.post_receive(alert(origin="hk-reject_before")))
        self.assertIsNone(plugin.status_change(alert(origin="hk-reject_before"), "expired", ""))

    def test_each_case_group_is_due_like_the_group_it_copies(self):
        for case, groups in trial.CASE_GROUPS.items():
            for name, spec in groups.items():
                with self.subTest(case=case, group=name):
                    source = trial.GROUPS["unshelve" if case == "stop" else "expire"]
                    self.assertEqual({k: v for k, v in spec.items() if k not in ("expect", "id_first")},
                                     {k: v for k, v in source.items() if k != "expect"})
                    self.assertGreater(max(m for m in [expiry_margin(spec)] + entry_margins(spec, "shelve")
                                           if m is not None), MARGIN - 1)
        self.assertEqual(trial.CASE_GROUPS["reject"]["reject_after"]["expect"], trial.GROUPS["expire"]["expect"])
        sql = trial.fixture_sql(10, trial.groups_for("reject"))
        self.assertEqual(sql.count("INSERT INTO alerts"), len(trial.GROUPS) + 2)
        self.assertIn("'hk-reject_before', 'exceptionAlert'", sql)
        self.assertEqual(trial.fixture_sql(10), trial.fixture_sql(10, trial.groups_for(None)))
        self.assertIs(trial.groups_for(None), trial.GROUPS)
        self.assertNotIn("stop_unshelve", trial.GROUPS)

    def test_a_stop_changes_only_the_unshelve_alerts_before_the_first_stop(self):
        seed = interleaved(seed_rows(3, case="stop"))
        expected = trial.expectations(seed, "stop")
        changed = trial.GROUPS["unshelve"]["expect"]
        self.assertEqual(expected["unshelve-001"], changed)
        for alert_id in ("unshelve-002", "unshelve-003", "unack-001", "unack-003", "unshelve-0015"):
            self.assertEqual(expected[alert_id], (trial.SAME, trial.SAME), alert_id)
        self.assertEqual(expected["expire-001"], trial.GROUPS["expire"]["expect"])
        self.assertIsNone(expected["due_twice-001"])
        plain = seed_rows(3)
        self.assertEqual(trial.expectations(plain), {i: trial.GROUPS[r["origin"][3:]]["expect"]
                                                    for i, r in plain.items()})

    def test_the_answers_of_the_passes_are_compared_with_the_case(self):
        route = [{"failed": {"http_status": 500, "message": trial.HOUSEKEEPING_FAILED, "errors": 4}},
                 {"failed": {"http_status": 500, "message": trial.HOUSEKEEPING_FAILED, "errors": 2}}]
        driver = [{"phases": {"expire": {"alerts": 6, "rejected": 4}}},
                  {"phases": {"expire": {"alerts": 2, "rejected": 2}}}]
        self.assertEqual(trial.pass_result_problems("reject", 2, {"route": route, "driver": driver}), [])
        found = trial.pass_result_problems("reject", 2, {"route": route[:1] + [{"listed": {}}], "driver": driver})
        self.assertEqual([(p["arm"], p["pass"], p["fact"]) for p in found],
                         [("route", 2, "http_status"), ("route", 2, "message"), ("route", 2, "errors")])
        stopped = {"failed": {"http_status": 500, "message": STOP_MESSAGE, "phase": "unshelve"}}
        self.assertEqual(trial.pass_result_problems("stop", 2, {"route": [stopped, stopped],
                                                                "driver": [stopped, stopped]}), [])
        other = {"failed": {"http_status": 500, "message": "other", "phase": "unack"}}
        found = trial.pass_result_problems("stop", 2, {"route": [stopped, other], "driver": [stopped, other]})
        self.assertEqual([(p["arm"], p["pass"], p["fact"]) for p in found],
                         [("route", 2, "message_has_plugin_text"), ("driver", 2, "phase"),
                          ("driver", 2, "message_has_plugin_text")])

    def test_each_case_passes_on_a_model_of_the_application(self):
        for case in trial.PLUGIN_CASES:
            with self.subTest(case=case):
                model = PluginModel(case)
                report = self.run_case(model)
                self.assertEqual(report["prediction_failures"], [])
                verdict = {"predictions_hold": True, "arms_equal_in_predicted_groups": True,
                           "pass_results_as_predicted": True}
                if case == "stop":
                    verdict["stop_has_alerts_before_and_after"] = True
                self.assertEqual(report["verdict"], verdict)
                self.assertEqual(report["plugin_case"]["case"], case)
                self.assertEqual(report["plugin_case"]["pass_result_problems"], [])
                self.assertIn("not covered", report["limits"])
                self.assertEqual(model.dropped, ["hk_route", "hk_driver"])
        report = self.run_case(PluginModel("stop"))
        changed = report["plugin_case"]["alerts_predicted_to_change_or_go"]
        self.assertEqual((changed["unshelve"], changed.get("unack", 0), changed.get("stop_unshelve", 0)), (1, 0, 0))
        self.assertEqual(report["passes"]["driver"][0]["failed"]["phase"], "unshelve")
        self.assertNotIn("unack", report["passes"]["driver"][0]["phases"])
        report = self.run_case(PluginModel("reject"))
        self.assertEqual([p["phases"]["expire"]["rejected"] for p in report["passes"]["driver"]], [6, 3])
        self.assertEqual([p["failed"]["errors"] for p in report["passes"]["route"]], [6, 3])

    def test_an_answer_that_is_not_the_predicted_one_makes_the_gate_false(self):
        report = self.run_case(PluginModel("reject", route_ok=True))
        self.assertFalse(report["verdict"]["pass_results_as_predicted"])
        self.assertEqual({p["arm"] for p in report["plugin_case"]["pass_result_problems"]}, {"route"})
        report = self.run_case(PluginModel("stop", driver_goes_on=True))
        self.assertFalse(report["verdict"]["pass_results_as_predicted"])
        self.assertFalse(report["verdict"]["predictions_hold"])  # The model then changes the later alerts.

    def test_the_real_ids_put_unshelve_alerts_on_both_sides_of_the_first_stop(self):
        def ids(name, rows, first=None):
            made = [str(uuid.UUID(hashlib.md5(f"hk-{name}-{i}".encode()).hexdigest())) for i in range(1, rows + 1)]
            return [first + x[1:] for x in made] if first else made

        first = trial.CASE_GROUPS["stop"]["stop_unshelve"]["id_first"]
        for rows in (10, 50, 500):  # each value that --rows accepts
            with self.subTest(rows=rows):
                stop = min(ids("stop_unshelve", rows, first))
                before = sum(i < stop for i in ids("unshelve", rows))
                self.assertTrue(0 < before < rows, before)
                self.assertEqual({len(i) for i in ids("stop_unshelve", rows, first)}, {36})
        plain = trial.id_sql("unshelve", trial.GROUPS["unshelve"])
        self.assertEqual(plain, "md5('hk-unshelve-' || i)::uuid::text")
        self.assertEqual(trial.id_sql("stop_unshelve", trial.CASE_GROUPS["stop"]["stop_unshelve"]),
                         "'8' || substr(md5('hk-stop_unshelve-' || i)::uuid::text, 2)")
        self.assertIn("'8' || substr(", trial.fixture_sql(10, trial.groups_for("stop")))
        self.assertNotIn("substr(", trial.fixture_sql(10))
        with self.assertRaises(ValueError):
            trial.id_sql("x", {"id_first": "8'"})
        report = self.run_case(PluginModel("stop", interleave=False))
        self.assertFalse(report["verdict"]["stop_has_alerts_before_and_after"])

    def test_without_a_case_the_report_and_the_application_stay_as_they_were(self):
        model = Model(rows=2)
        report = trial.run_housekeeping_trial(model.sql, model.clone, model.drop, model.serve, rows=2, batch=2)
        self.assertNotIn("plugin_case", report)
        self.assertIn("each_pass_completed", report["verdict"])
        self.assertNotIn("plugins", trial.LAB_APP)
        compile(trial.LAB_APP_CASES, "lab_app.py", "exec")
        self.assertIn("plugins.plugins[NAME] = LabCases()", trial.LAB_APP_CASES)
        self.assertEqual(trial.failure(500, {"message": "x", "errors": None}), {"http_status": 500, "message": "x"})
        self.assertEqual(trial.failure(500, {"message": "x", "errors": ["a", "b"]}),
                         {"http_status": 500, "message": "x", "errors": 2})

    def test_a_plugin_case_is_not_a_desk_trial(self):
        argv = ["housekeeping_trial.py", "--disposable-local", "--desk", "--plugin-case", "stop"]
        with unittest.mock.patch("sys.argv", argv), unittest.mock.patch("sys.stderr"), \
                self.assertRaises(SystemExit) as stopped:
            trial.main()
        self.assertEqual(stopped.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
