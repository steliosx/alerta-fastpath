"""Exercise the summary trial's verdicts and its arithmetic without a server."""

from collections import defaultdict
import unittest
import unittest.mock

from bench import summary_trial as trial


def alerts(rows):
    """The fixture's shape in Python: services, severity entries, tenants and durations."""
    for i in range(1, rows + 1):
        services = [] if i % 11 == 0 else ["Web", f"Db{i % 4}"] if i % 3 == 0 else [f"Svc{i % 4}"]
        yield {
            "id": i, "event": f"Event{i % 17}", "services": services, "duplicates": i % 13,
            "life": (i % 29) * 60, "severity_entries": sum((i + j) % 2 == 0 and i % 10 != 7 for j in range(1, i % 6 + 1)),
        }


def existing(rows):
    """One row per alert, service and severity entry, then the sums."""
    groups = defaultdict(lambda: [0, 0, 0, set()])
    for a in alerts(rows):
        for _ in a["services"]:
            for _ in range(a["severity_entries"]):
                g = groups[a["event"]]
                g[0] += 1
                g[1] += a["duplicates"]
                g[2] += a["life"]
                g[3].add(a["id"])
    return {k: (v[0], v[1], v[2], frozenset(v[3])) for k, v in groups.items()}


def proposal(rows):
    """One row per alert and service, weighted by the number of severity entries."""
    groups = defaultdict(lambda: [0, 0, 0, set()])
    for a in alerts(rows):
        n = a["severity_entries"]
        if n == 0:
            continue
        for _ in a["services"]:
            g = groups[a["event"]]
            g[0] += n
            g[1] += a["duplicates"] * n
            g[2] += a["life"] * n
            g[3].add(a["id"])
    return {k: (v[0], v[1], v[2], frozenset(v[3])) for k, v in groups.items()}


def row(group, count, **extra):
    return dict({"group_value": group, "count": count, "duplicate_count": count, "resources": [[group, group]]}, **extra)


class SummaryTrialTests(unittest.TestCase):
    def test_weighted_sums_equal_the_multiplied_rows(self):
        self.assertEqual(existing(600), proposal(600))
        shape = list(alerts(600))
        self.assertTrue(any(not a["services"] and a["severity_entries"] for a in shape))
        self.assertTrue(any(a["services"] and not a["severity_entries"] for a in shape))
        self.assertTrue(any(len(a["services"]) == 2 and a["severity_entries"] > 1 for a in shape))
        self.assertTrue(any(a["id"] % 6 and a["id"] % 10 == 7 and not a["severity_entries"] for a in shape))

    def test_fixture_has_both_tenants_and_equal_entry_times(self):
        text = trial.fixture_sql(1000)
        self.assertIn("WHEN 0 THEN 'other' WHEN 1 THEN 'acme'", text)
        self.assertIn("(j / 2) * interval '1 minute'", text)
        self.assertIn("(i + j) % 2 = 0 AND i % 10 <> 7 THEN 'severity'", text)
        self.assertIn("generate_series(1, 1000)", text)

    def test_identical_results_pass_and_ties_are_counted(self):
        rows = [row("a", 5), row("b", 3), row("c", 3)]
        swapped = [rows[0], rows[2], rows[1]]
        facts = trial.compare("x/flapping", rows, swapped, rows, swapped)
        self.assertEqual(facts["groups"], 3)
        self.assertEqual(facts["tied_sort_keys"], 1)
        self.assertEqual(facts["sum_count"], 11)
        self.assertFalse(facts["first_rows_identical"])

    def test_a_changed_number_is_refused(self):
        rows = [row("a", 5), row("b", 3)]
        other = [row("a", 5), row("b", 3, duplicate_count=4)]
        with self.assertRaisesRegex(RuntimeError, "complete result"):
            trial.compare("x/flapping", rows, other, rows, other)

    def test_a_changed_key_order_is_refused(self):
        rows = [row("a", 5), row("b", 3)]
        with self.assertRaisesRegex(RuntimeError, "order of the first"):
            trial.compare("x/flapping", rows, rows, rows, rows[::-1])

    def test_an_empty_case_and_a_short_page_are_refused(self):
        with self.assertRaisesRegex(RuntimeError, "proves nothing"):
            trial.compare("x/flapping", [], [], [], [])
        rows = [row("a", 5), row("b", 3)]
        with self.assertRaisesRegex(RuntimeError, "number of rows"):
            trial.compare("x/flapping", rows, rows, rows[:1], rows[:1])

    def test_a_foreign_limited_row_is_refused(self):
        rows = [row("a", 5), row("b", 3)]
        top = [row("a", 5), row("z", 3)]
        with self.assertRaisesRegex(RuntimeError, "complete result lacks"):
            trial.compare("x/flapping", rows, rows, top, top)

    def test_a_repeated_tied_row_is_refused(self):
        rows = [row("z", 9), row("a", 3), row("b", 3)]
        twice = [row("z", 9), row("a", 3), row("a", 3)]
        with unittest.mock.patch.object(trial, "TOPN", 3):
            self.assertEqual(trial.compare("x/flapping", rows, rows, rows, [rows[0], rows[2], rows[1]])["groups"], 3)
            with self.assertRaisesRegex(RuntimeError, "more times"):
                trial.compare("x/flapping", rows, rows, rows, twice)
            with self.assertRaisesRegex(RuntimeError, "more times"):
                trial.compare("x/flapping", rows, rows, twice, rows)
        four = rows + [row("c", 3)]
        with unittest.mock.patch.object(trial, "TOPN", 2):
            # The cutoff is inside the tie: each tied group is legal, the same one two times is not.
            for second in four[1:]:
                trial.compare("x/flapping", four, four, four[:2], [four[0], second])
        with unittest.mock.patch.object(trial, "TOPN", 3):
            with self.assertRaisesRegex(RuntimeError, "more times"):
                trial.compare("x/flapping", four, four, four[:3], [four[0], four[3], four[3]])

    def test_plan_executions_are_read_from_every_level(self):
        plan = {"Plan": {"Node Type": "Limit", "Actual Loops": 1, "Plans": [
            {"Node Type": "Aggregate", "Parent Relationship": "SubPlan", "Subplan Name": "SubPlan 1",
             "Actual Loops": 1000, "Plans": [
                 {"Node Type": "Function Scan", "Alias": "hist", "Actual Loops": 1000}]},
            {"Node Type": "Aggregate", "Parent Relationship": "SubPlan", "Subplan Name": "SubPlan 2",
             "Actual Loops": 814, "Plans": [
                 {"Node Type": "Function Scan", "Alias": "hist", "Actual Loops": 814}]},
            {"Node Type": "Function Scan", "Alias": "svc", "Actual Loops": 1000}]},
            "Execution Time": 1.5, "Planning Time": 0.5}
        facts = trial.plan_facts(plan)
        self.assertEqual(facts["subplans"], [{"name": "SubPlan 1", "executions": 1000},
                                             {"name": "SubPlan 2", "executions": 814}])
        self.assertEqual(facts["history_scans"], [1000, 814])
        self.assertEqual(facts["execution_ms"], 1.5)

    def test_the_query_source_is_resolved_apart_from_the_harness(self):
        import subprocess, tempfile
        from pathlib import Path
        head = subprocess.check_output(["git", "-C", str(trial.ROOT), "rev-parse", "HEAD"], text=True).strip()
        named = trial.source_identity(trial.ROOT, trial.ROOT, "HEAD")
        self.assertEqual(named, {"mode": "commit", "given": "HEAD", "commit": head, "modified": False})
        folder = trial.source_identity(trial.ROOT, trial.ROOT, None)
        self.assertEqual((folder["mode"], folder["given"], folder["commit"]), ("folder", ".", head))
        self.assertIn(folder["modified"], (True, False))
        with self.assertRaisesRegex(RuntimeError, "no commit"):
            trial.source_identity(trial.ROOT, trial.ROOT, "no-such-ref-for-the-trial")
        with tempfile.TemporaryDirectory() as other:
            self.assertEqual(trial.source_identity(trial.ROOT, other, None),
                             {"mode": "folder", "given": Path(other).name, "commit": None, "modified": None})
        # A folder inside a repository is not that repository's commit.
        inside = trial.source_identity(trial.ROOT, trial.ROOT / "bench", None)
        self.assertEqual(inside, {"mode": "folder", "given": "bench", "commit": None, "modified": None})
        # A report is published: no form of the identity holds a full local path.
        for identity in (named, folder, inside):
            self.assertNotIn(str(trial.ROOT.parent), trial.json.dumps(identity))

    def test_the_fenced_form_differs_from_the_read_time_form_by_the_fence_only(self):
        self.assertEqual(trial.READ_ONCE, trial.READ_TIME.replace("WHERE {where})", "WHERE {where} OFFSET 0)"))
        self.assertEqual(trial.READ_ONCE.format(where="1=1").count("count(*)"), 1)
        self.assertEqual(set(trial.STORAGE_FREE) | {"existing", "counted"}, set(trial.FORMS))

    def test_standing_sorts_by_life_time(self):
        rows = [row("a", 1, life_time="02:00:00"), row("b", 9, life_time="01:00:00")]
        self.assertEqual(trial.sort_key("x/standing"), "life_time")
        self.assertEqual(trial.compare("x/standing", rows, rows, rows, rows)["tied_sort_keys"], 0)

    def test_changes_are_single_statements_with_the_history_limit(self):
        groups = trial.mutations(1000)
        self.assertEqual([len(v) for v in groups.values()], [trial.DUPLICATES, trial.APPENDS, trial.BUSY_APPENDS, 3, 9])
        for statement in groups["duplicate"]:
            self.assertIn("'{}'::history[] || history)[1:100]", statement)
            self.assertNotIn("ROW(", statement)
        for statement in groups["append_spread"] + groups["append_busy"] + groups["append_late"]:
            self.assertIn("|| history)[1:100]", statement)
            self.assertEqual(statement.count(";"), 0)
        kinds = ["'severity'" in s.split("'appended'")[1] for s in groups["append_busy"]]
        self.assertEqual(kinds[:4], [True, False, True, False])
        self.assertGreater(trial.BUSY_APPENDS, trial.HISTORY_LIMIT)
        self.assertTrue(all("timestamp '2024-06-01'" in s for s in groups["append_late"]))
        text = " ".join(groups["changes"])
        for part in ("customer = 'other'", "customer = 'acme'", "customer = NULL", "event = 'Moved'",
                     "history = NULL", "DELETE FROM alerts", "INSERT INTO alerts"):
            self.assertIn(part, text)
        self.assertEqual(sum(s.lstrip().startswith("DELETE") for s in groups["changes"]), 1)
        self.assertEqual(sum(s.lstrip().startswith("INSERT") for s in groups["changes"]), 1)

    def test_a_count_that_differs_from_a_recount_is_refused(self):
        self.assertEqual(trial.count_table_facts("1000|1000|1000"), 1000)
        for output in ("1000|999|999", "1000|1000|999"):
            with self.assertRaisesRegex(RuntimeError, "differ from a recount"):
                trial.count_table_facts(output)

    def test_a_change_must_change_exactly_one_alert(self):
        seen = []

        def sql(db, statement, changed="1"):
            seen.append(statement)
            return f"{changed}\n123"

        wal = trial.apply_mutations(sql, 1000)
        self.assertEqual(wal["changes"], {"plain": [123] * 9, "counted": [123] * 9})
        self.assertTrue(all("RETURNING 1) SELECT count(*) FROM changed" in s for s in seen))
        with self.assertRaisesRegex(RuntimeError, "exactly one alert"):
            trial.apply_mutations(lambda db, s: sql(db, s, changed="0"), 1000)

    def test_wal_summary_keeps_both_databases_apart(self):
        summary = trial.wal_summary({"changes": {"plain": [10, 30, 20], "counted": [40, 60, 50]}})
        self.assertEqual(summary["changes"]["plain"], {"commits": 3, "median_bytes": 20, "max_bytes": 30, "total_bytes": 60})
        self.assertEqual(summary["changes"]["counted"]["median_bytes"], 50)

    def test_every_form_is_compared_with_the_existing_one_on_the_plain_database(self):
        good = [row("a", 5), row("b", 3)]
        calls = []

        def sql(db, statement, bad=None):
            calls.append((db, statement))
            if "customer IS DISTINCT" in statement:
                return "0"
            rows = good[:1] + [row("b", 4)] if bad and bad in statement and db == "counted" else good
            return "\n".join(trial.json.dumps(r) for r in rows)

        statements = {"tenant_x/flapping": {"existing": "EXISTING", "read_time": "READ", "read_once": "ONCE",
                                            "counted": "COUNTED"}}
        facts = trial.check_cases(sql, statements)
        self.assertEqual(sorted(facts["tenant_x/flapping"]),
                         ["counted_on_counted", "existing_on_counted", "read_once_on_counted", "read_once_on_plain",
                          "read_time_on_counted", "read_time_on_plain"])
        self.assertTrue(any(db == "plain" and s.startswith("SELECT to_jsonb(t) FROM (ONCE LIMIT") for db, s in calls))
        self.assertTrue(any(db == "plain" and "EXISTING" in s for db, s in calls))
        self.assertEqual(sum("customer IS DISTINCT" in s for _, s in calls), 2)
        with self.assertRaisesRegex(RuntimeError, "complete result"):
            trial.check_cases(lambda db, s: sql(db, s, bad="COUNTED"), statements)

    def test_a_foreign_alert_in_a_tenant_summary_is_refused(self):
        good = [row("a", 5)]
        with self.assertRaisesRegex(RuntimeError, "not the tenant's"):
            trial.check_cases(
                lambda db, s: "1" if "customer IS DISTINCT" in s else trial.json.dumps(good[0]),
                {"tenant_x/flapping": {"existing": "E", "read_time": "R", "read_once": "O", "counted": "C"}})

    def test_the_lab_needs_the_disposable_flag(self):
        with self.assertRaises(SystemExit):
            import contextlib, io, sys
            with contextlib.redirect_stderr(io.StringIO()), unittest.mock.patch.object(sys, "argv", ["summary_trial.py"]):
                trial.main()


if __name__ == "__main__":
    unittest.main()
