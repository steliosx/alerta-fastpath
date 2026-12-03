"""Exercise the housekeeping trial's fixture, checks and loops without a server."""

from contextlib import contextmanager
import copy
import json
from pathlib import Path
import re
import unittest
import unittest.mock
from urllib.parse import parse_qs, urlsplit

from bench import housekeeping_trial as trial

ROOT = Path(__file__).resolve().parents[1]
DRIVER = (ROOT / "bench" / "housekeeping_driver.py").read_text()
BACKEND = (ROOT / "alerta" / "database" / "backends" / "postgres" / "base.py").read_text()
MARGIN = trial.HOUR


def seed_rows(rows=2):
    """The rows that fixture_sql() describes, with ages in place of times."""
    out = {}
    for name, spec in trial.GROUPS.items():
        for i in range(1, rows + 1):
            alert_id = f"{name}-{i:03}"
            out[alert_id] = {
                "id": alert_id, "origin": f"hk-{name}", "status": spec["status"], "severity": spec["severity"],
                "timeout": spec["timeout"], "last_receive_time": -spec["last_receive_age"],
                "update_time": -spec["update_age"],
                "history": [{"id": alert_id, "status": e["status"], "type": e["type"], "update_time": -e["age"],
                             "user": "seed", "timeout": e["timeout"]} for e in spec["history"]],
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

    def __init__(self, rows=2, wrong=None, steps_over=False, refuse=None):
        self.refuse = refuse
        self.dbs = {"seed": seed_rows(rows)}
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
    def change(row, status, kind):
        row["status"], row["update_time"] = status, 5
        row["history"].insert(0, {"id": row["id"], "status": status, "type": kind, "update_time": 5,
                                  "user": trial.LOGIN, "timeout": 86400})

    @contextmanager
    def serve(self, db):
        arm = db[len("hk_"):]

        def http(path):
            self.requests.append((db, path))
            url = urlsplit(path)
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

    def test_the_lab_needs_the_disposable_flag(self):
        with unittest.mock.patch("sys.argv", ["housekeeping_trial.py"]), unittest.mock.patch("sys.stderr"), \
                self.assertRaises(SystemExit):
            trial.main()


if __name__ == "__main__":
    unittest.main()
