"""Exercise the aged-table trial's plan, fixture, checks and order of steps without a server."""

from collections import Counter
from contextlib import contextmanager
import json
from pathlib import Path
import re
import subprocess
import sys
import unittest

from bench import aged_table_trial as trial

ROOT = Path(__file__).resolve().parents[1]
BACKEND = (ROOT / "alerta" / "database" / "backends" / "postgres" / "base.py").read_text()
ALARMS = (ROOT / "alerta" / "models" / "alarms" / "alerta.py").read_text()
SETTINGS = (ROOT / "alerta" / "settings.py").read_text()


class Model:
    """A small model of the receive route and of the statistics, written from the source:
    the same severity is a duplicate, another severity is a correlation."""

    def __init__(self, *, wrong_state=False, stats_lag=0, hot=0, refuse=False, version=180007):
        self.dbs, self.events = {}, []
        self.version = version
        self.wrong_state, self.stats_lag, self.hot, self.refuse = wrong_state, stats_lag, hot, refuse

    def clone(self, db):
        self.events.append(("clone", db))
        self.dbs[db] = {"rows": {}, "options": None, "toast_options": None, "ins": 0, "upd": 0, "reads": 0,
                        "index": False}

    def drop(self, db):
        self.events.append(("drop", db))
        del self.dbs[db]

    def sql(self, db, statement):
        d = self.dbs[db]
        if statement.startswith("ALTER TABLE alerts SET"):
            self.events.append(("alter", db))
            fill = re.search(r"fillfactor = (\d+)", statement).group(1)
            threshold = re.search(r"\bautovacuum_vacuum_threshold = (\d+)", statement).group(1)
            scale = re.search(r"\bautovacuum_vacuum_scale_factor = ([\d.]+)", statement).group(1)
            d["options"] = [f"fillfactor={fill}", f"autovacuum_vacuum_threshold={threshold}",
                            f"autovacuum_vacuum_scale_factor={float(scale)}"]
            d["toast_options"] = d["options"][1:]
            d["index"] = trial.RECENT_INDEX in statement
            return ""
        if "INSERT INTO alerts" in statement:
            self.events.append(("insert", db))
            rows = int(re.search(r"generate_series\(1, (\d+)\)", statement).group(1))
            d["rows"] = trial.seed_state(rows)
            d["ins"] += rows * len(trial.GROUPS)
            return ""
        if statement.startswith("VACUUM"):
            self.events.append((statement, db))
            return ""
        if statement is trial.SIZES:
            return json.dumps({"heap_bytes": 1, "toast_bytes": 1, "index_bytes": 1})
        if statement is trial.WAL:
            return "0"
        if statement is trial.HISTORY_BYTES:
            return "{}"
        if statement == "SHOW server_version_num":
            return str(self.version)
        if statement is trial.OUT_OF_LINE:
            return json.dumps({"age-capped": len(d["rows"]) // 2, "age-fresh": 0})
        if statement is trial.STATS:
            d["reads"] += 1
            upd = d["upd"] if d["reads"] > self.stats_lag else 0
            hot = 0 if d["index"] else self.hot
            return json.dumps({"heap": {"n_tup_ins": d["ins"], "n_tup_upd": upd, "n_tup_hot_upd": hot,
                                        "autovacuum_count": 1},
                               "toast": {"autovacuum_count": 0, "n_tup_ins": d["upd"] * 2},
                               "options": d["options"], "toast_options": d["toast_options"]})
        if statement is trial.STATE:
            rows = [dict(row, resource=key) for key, row in sorted(d["rows"].items())]
            if self.wrong_state and rows:
                rows[0]["duplicate_count"] += 1
            return json.dumps(rows)
        raise AssertionError(f"Unexpected SQL: {statement[:60]}")

    @contextmanager
    def serve(self, db):
        self.events.append(("serve", db))
        d = self.dbs[db]

        def http(path, method="GET", body=None):
            if method == "GET":
                return 200, {}
            if self.refuse:
                return 500, {}
            row = d["rows"][body["resource"]]
            if body["severity"] == row["severity"]:
                row.update(duplicate_count=row["duplicate_count"] + 1, repeat=True)
            else:
                row.update(previous_severity=row["severity"], severity=body["severity"], duplicate_count=0,
                           repeat=False, history_len=min(100, row["history_len"] + 1), newest_type="severity",
                           trend_indication="lessSevere" if body["severity"] == "minor" else "moreSevere")
            d["upd"] += 1
            return 201, {}
        yield http


def run(model, **kw):
    args = dict(rows=40, rounds=40, stripes=20, clients=2, pause=0, recent_index=False, reverse=False,
                latency_statement=False, sleep=lambda s: None)
    args.update(kw)
    return trial.run_aged_trial(model.sql, model.clone, model.drop, model.serve, **args)


class PlanTests(unittest.TestCase):

    def test_each_round_sends_one_request_for_each_alert_of_its_stripe(self):
        work = trial.plan(40, 60, 20)
        self.assertEqual(60, len(work))
        for number, round_ in enumerate(work):
            self.assertEqual({(g, i) for g in trial.GROUPS for i in range(1, 41) if i % 20 == number % 20},
                             {(g, i) for g, i, _ in round_})
            self.assertEqual(len(round_), len(set((g, i) for g, i, _ in round_)))
            self.assertEqual(1, len({k for _, _, k in round_}))
        per_alert = Counter((g, i, k) for r in work for g, i, k in r)
        for g in trial.GROUPS:
            for i in range(1, 41):
                self.assertEqual(2, per_alert[(g, i, "duplicate")])
                self.assertEqual(1, per_alert[(g, i, "severity")])

    def test_visits_alternate_duplicate_then_severity(self):
        visits = [k for r in trial.plan(40, 60, 20) for g, i, k in r if (g, i) == ("fresh", 7)]
        self.assertEqual(["duplicate", "severity", "duplicate"], visits)

    def test_prediction_follows_each_change(self):
        state = trial.predicted(40, 40, 20)
        capped, fresh = state["age-capped-1"], state["age-fresh-1"]
        self.assertEqual(100, capped["history_len"])  # Stays at the limit
        self.assertEqual(2, fresh["history_len"])
        for row in state.values():
            self.assertEqual("minor", row["severity"])
            self.assertEqual("major", row["previous_severity"])
            self.assertEqual("lessSevere", row["trend_indication"])
            self.assertEqual("severity", row["newest_type"])
            self.assertEqual(0, row["duplicate_count"])  # The severity change is the last request
            self.assertFalse(row["repeat"])
        after = trial.predicted(40, 60, 20)["age-fresh-1"]
        self.assertEqual((1, True, 2), (after["duplicate_count"], after["repeat"], after["history_len"]))

    def test_one_round_separates_the_two_autovacuum_settings(self):
        """A round leaves more dead rows than the tight threshold and less than half the loose one."""
        for rows in trial.ROWS:
            for stripes in trial.STRIPES:
                dead = trial.dead_rows_per_round(rows, stripes)
                for arm in trial.TIGHT:
                    self.assertGreater(dead, 1.5 * trial.threshold(arm, rows), (rows, stripes))
                for arm in trial.LOOSE:
                    self.assertLess(dead, 0.5 * trial.threshold(arm, rows), (rows, stripes))

    def test_fixture_entries_newest_first_with_the_request_value(self):
        sql = trial.fixture_sql(10)
        self.assertEqual(2, sql.count("INSERT INTO alerts"))
        self.assertIn("generate_series(0, 99) AS k ORDER BY k", sql)
        self.assertIn("generate_series(0, 0) AS k ORDER BY k", sql)
        self.assertIn("(3600 + 60 * k)", sql)  # k = 0 is the newest entry and comes first
        self.assertIn("CASE WHEN k = 99 THEN 'new'", sql)
        self.assertIn(f"'{trial.VALUE}'", sql)
        # Each entry has its own id, as each receipt has in the application
        self.assertIn("ARRAY(SELECT ROW(md5(id || '-' || k)::uuid::text,", sql)
        self.assertIn("History(\n                id=self.id,", (ROOT / "alerta" / "models" / "alert.py").read_text())
        self.assertEqual(trial.VALUE, trial.payload("fresh", 1, "major")["value"])
        self.assertNotIn("status", trial.payload("fresh", 1, "major"))  # The default status: open

    def test_options_are_written_as_postgresql_shows_them(self):
        for arm, (fill, threshold, scale) in trial.ARMS.items():
            sql = trial.storage_sql(arm, False)
            heap, toast = trial.expected_options(arm)
            self.assertIn(f"fillfactor = {fill}", sql)
            self.assertIn(f"toast.autovacuum_vacuum_scale_factor = {scale}", sql)
            self.assertIn(f"autovacuum_vacuum_scale_factor={scale}", heap)
            self.assertNotIn(trial.RECENT_INDEX, sql)
            self.assertTrue(all("fillfactor" not in o for o in toast))
        self.assertEqual({"autovacuum_vacuum_scale_factor=0.2", "autovacuum_vacuum_threshold=50",
                          "fillfactor=100"}, trial.expected_options("ff100_av50")[0])
        self.assertIn(trial.RECENT_INDEX, trial.storage_sql("ff75_av10", True))

    def test_the_source_still_reads_as_predicted(self):
        """The prediction rests on these lines. A change to one of them makes this test fail."""
        dedup = BACKEND[BACKEND.index("def dedup_alert"):BACKEND.index("def correlate_alert")]
        self.assertIn("history=(%(history)s || history)[1:{limit}]", dedup)
        self.assertIn("last_receive_time=%(last_receive_time)s", dedup)
        correlate = BACKEND[BACKEND.index("def correlate_alert"):BACKEND.index("def create_alert")]
        self.assertIn("last_receive_time=%(last_receive_time)s", correlate)
        self.assertIn("duplicate_count=%(duplicate_count)s", correlate)
        self.assertRegex(SETTINGS, r"(?m)^HISTORY_LIMIT = 100\b")
        self.assertRegex(SETTINGS, r"(?m)^HISTORY_ON_VALUE_CHANGE = True\b")
        major = int(re.search(r"Severity\.Major: (\d+)", ALARMS).group(1))
        minor = int(re.search(r"Severity\.Minor: (\d+)", ALARMS).group(1))
        self.assertLess(major, minor)  # A lower number is more severe: major to minor is lessSevere


class RunTests(unittest.TestCase):

    def test_each_gate_true_on_the_model(self):
        report = run(Model())
        self.assertTrue(all(report["verdict"].values()), report["verdict"])
        self.assertEqual(list(trial.ARMS), report["plan"]["arm_order"])
        self.assertEqual(40 * 2 * 40 // 20, report["plan"]["requests_per_arm"])
        arm = report["arms"]["ff75_av50"]
        self.assertEqual(160, arm["stats_during_churn"]["heap"]["n_tup_upd"])
        self.assertEqual(0, arm["stats_during_churn"]["heap"]["n_tup_ins"])  # The fixture is before the churn
        self.assertEqual(2.0, arm["toast_rows_written_per_request"])
        self.assertEqual("made", report["observations"]["autovacuum_comparison"])
        self.assertFalse(report["observations"]["latency_statement"])

    def test_options_come_before_the_fixture_in_each_arm(self):
        model = Model()
        run(model)
        for arm in trial.ARMS:
            db = f"arm_{arm}"
            steps = [step for step, name in model.events if name == db]
            self.assertEqual(["clone", "alter", "insert", "VACUUM ANALYZE alerts", "serve", "VACUUM (ANALYZE) alerts",
                              "VACUUM FULL alerts", "serve", "drop"], steps)

    def test_reverse_runs_the_arms_in_the_other_order(self):
        model = Model()
        report = run(model, reverse=True)
        self.assertEqual(list(trial.ARMS)[::-1], report["plan"]["arm_order"])
        self.assertEqual([f"arm_{a}" for a in list(trial.ARMS)[::-1]], [n for s, n in model.events if s == "clone"])

    def test_a_wrong_row_makes_the_state_gates_false(self):
        report = run(Model(wrong_state=True))
        self.assertFalse(report["verdict"]["state_as_planned"])
        arm = report["arms"]["ff100_av50"]
        self.assertEqual(1, arm["state_problem_count"])
        self.assertIn("duplicate_count", arm["state_problems"][0]["fields"])
        self.assertTrue(report["verdict"]["arms_same_state"])  # The same wrong row in each arm
        self.assertTrue(report["observations"]["autovacuum_comparison"].startswith("no verdict"))

    def test_a_refused_request_makes_its_gate_false(self):
        report = run(Model(refuse=True))
        self.assertFalse(report["verdict"]["each_request_201"])
        self.assertFalse(report["verdict"]["state_as_planned"])
        self.assertEqual({"500": 160}, report["arms"]["ff75_av10"]["requests"])

    def test_late_statistics_are_read_again(self):
        report = run(Model(stats_lag=3))
        self.assertTrue(report["verdict"]["stats_counted"])
        late = run(Model(stats_lag=10 ** 6))
        self.assertFalse(late["verdict"]["stats_counted"])

    def test_recent_index_gate(self):
        report = run(Model(hot=5), recent_index=True)
        self.assertTrue(report["verdict"]["no_hot_update_with_recent_index"])
        without = run(Model(hot=5))
        self.assertNotIn("no_hot_update_with_recent_index", without["verdict"])
        self.assertEqual(round(5 / 160, 4), without["observations"]["hot_share"]["ff100_av50"])

    def test_no_tight_autovacuum_gives_no_comparison(self):
        model = Model()
        original = model.sql

        def sql(db, statement):
            out = original(db, statement)
            if statement is trial.STATS and db.endswith("_av10"):
                data = json.loads(out)
                data["heap"]["autovacuum_count"] = 0
                return json.dumps(data)
            return out
        model.sql = sql
        report = run(model)
        self.assertTrue(all(report["verdict"].values()))
        self.assertTrue(report["observations"]["autovacuum_comparison"].startswith("no verdict"))

    def test_out_of_line_rows_only_from_postgresql_17(self):
        report = run(Model())
        self.assertEqual({"age-capped": 40, "age-fresh": 0}, report["arms"]["ff100_av50"]["history_out_of_line_rows"])
        old = run(Model(version=160004))
        self.assertEqual("not available", old["arms"]["ff100_av50"]["history_out_of_line_rows"])

    def test_report_has_no_local_path(self):
        text = json.dumps(run(Model(), latency_statement=True))
        self.assertNotIn(str(Path.home()), text)
        self.assertNotIn("/tmp", text)
        self.assertTrue(json.loads(text)["observations"]["latency_statement"])


class CommandTests(unittest.TestCase):

    def test_only_listed_values(self):
        for extra in (["--rows", "250"], ["--rounds", "12"], ["--stripes", "4"], ["--pause-seconds", "1"], []):
            result = subprocess.run([sys.executable, "-B", str(ROOT / "bench" / "aged_table_trial.py"), *extra],
                                    capture_output=True, text=True, cwd=ROOT)
            self.assertEqual(2, result.returncode, result.stderr)


if __name__ == "__main__":
    unittest.main()
