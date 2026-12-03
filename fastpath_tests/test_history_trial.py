"""Exercise the history trial's verdicts and the models of its two proposals without a server."""

import random
import unittest
import unittest.mock

from bench import history_trial as trial

LIMIT = trial.HISTORY_LIMIT
NEWEST = float("inf")  # The place of an entry without a time in a descending order


def when(entry):
    return NEWEST if entry is None else entry


def ordered(alerts):
    """Every entry of the limited arrays as (time, alert, position), in the reference order."""
    rows = [(time, alert, position) for alert, history in alerts.items()
            for position, time in enumerate(history[:LIMIT], 1)]
    return sorted(rows, key=lambda row: (-when(row[0]), row[1], row[2]))


def candidates(alerts, needed):
    """The proposal: the alerts with the newest entries first, then only their entries."""
    with_entries = {alert: history for alert, history in alerts.items() if history[:LIMIT]}
    newest = sorted(with_entries, key=lambda alert: (-max(map(when, with_entries[alert][:LIMIT])), alert))
    return ordered({alert: alerts[alert] for alert in newest[:needed]})


def random_alerts(rng, count):
    """Few distinct times, so that equal times are common; some entries without a time."""
    return {f"alert-{n:03}": [None if rng.random() < 0.02 else rng.randrange(12)
                              for _ in range(rng.choice((0, 0, 1, 2, 5, 9)))] for n in range(count)}


def row(time, name="a", **extra):
    return {"resource": name, "customer": None, "id": f"{name}-{time}", "update_time": time, **extra}


class HistoryTrialTests(unittest.TestCase):
    def test_the_first_alerts_by_newest_entry_hold_the_first_entries(self):
        rng = random.Random(11)
        for _ in range(300):
            alerts = random_alerts(rng, rng.randrange(1, 40))
            every = ordered(alerts)
            for size, page in ((1, 1), (3, 1), (10, 1), (4, 3)):
                offset = (page - 1) * size
                self.assertEqual(candidates(alerts, offset + size)[offset:offset + size], every[offset:offset + size])

    def test_one_alert_less_than_the_page_needs_is_not_enough(self):
        alerts = {"a": [5], "b": [4], "c": [3]}
        self.assertNotEqual(candidates(alerts, 2)[:3], ordered(alerts)[:3])

    def test_the_trigger_plan_for_an_append_a_duplicate_and_a_replacement(self):
        self.assertEqual(trial.plan_sync(["b", "a"], ["c", "b", "a"]), (1, 2))
        self.assertEqual(trial.plan_sync(["b", "a"], ["d", "c", "b"]), (2, 1))
        self.assertEqual(trial.plan_sync(["b", "a"], ["b"]), (0, 1))
        self.assertEqual(trial.plan_sync(["b", "a"], []), (0, 0))
        self.assertEqual(trial.plan_sync([], ["b", "a"]), (2, 0))
        self.assertEqual(trial.plan_sync(["b", "a"], ["x"]), (1, 0))

    def test_the_trigger_model_keeps_the_table_equal_to_the_array(self):
        rng = random.Random(7)
        for _ in range(40):
            history, table, replaced = [], [], 0
            for step in range(260):
                kind = rng.random()
                if kind < 0.80:
                    # Repeated values make more than one k possible.
                    new = ([rng.randrange(4)] + history)[:LIMIT]
                elif kind < 0.88:
                    new = list(history)
                elif kind < 0.93:
                    new = ([rng.randrange(4), rng.randrange(4)] + history)[:LIMIT]
                elif kind < 0.96:
                    new = history[:rng.randrange(len(history) + 1)]
                else:
                    new = [f"other-{step}"]
                table, was_replaced = trial.apply_sync(table, history, new)
                replaced += was_replaced
                history = new
                self.assertEqual(trial.projection(table), history)
                self.assertEqual(len({seq for seq, _ in table}), len(table))
            self.assertLessEqual(len(table), LIMIT)

    def test_an_append_at_the_limit_inserts_one_row_and_deletes_one(self):
        history = list(range(LIMIT, 0, -1))
        table = [(seq, seq) for seq in range(1, LIMIT + 1)]
        self.assertEqual(trial.projection(table), history)
        after, replaced = trial.apply_sync(table, history, [LIMIT + 1] + history)
        self.assertFalse(replaced)
        self.assertEqual(set(after) - set(table), {(LIMIT + 1, LIMIT + 1)})
        self.assertEqual(set(table) - set(after), {(1, 1)})

    def test_only_a_whole_replacement_is_counted(self):
        table = [(1, "a"), (2, "b")]
        self.assertTrue(trial.apply_sync(table, ["b", "a"], ["x"])[1])
        self.assertFalse(trial.apply_sync(table, ["b", "a"], [])[1])
        self.assertFalse(trial.apply_sync([], [], ["x"])[1])
        self.assertFalse(trial.apply_sync(table, ["b", "a"], ["c", "b", "a"])[1])
        self.assertEqual(trial.apply_sync(table, ["b", "a"], ["b", "a"]), (table, False))

    def test_fixture_and_changes_have_the_cases_that_the_checks_need(self):
        depths = [trial.depth(i) for i in range(1, 1001)]
        self.assertIn(None, depths)
        self.assertIn(0, depths)
        self.assertGreater(max(d for d in depths if d is not None), LIMIT)
        fixture = trial.fixture_sql(1000)
        for text in ("'rare'", "'acme'", "'other'", "i = 53 AND j = 2 THEN NULL", "generate_series(1, 1000)"):
            self.assertIn(text, fixture)
        groups = trial.changes(1000)
        self.assertEqual(len(groups["duplicate_deep"]), trial.DEEP_DUPLICATES)
        self.assertEqual(len(groups["rewrite"]), trial.REWRITES)
        repeat = groups["duplicate_repeat"]
        self.assertEqual(len(repeat), trial.SHORT_TARGETS * trial.REPEATS)
        self.assertEqual(len(set(repeat)), trial.SHORT_TARGETS)
        self.assertEqual(repeat[0], repeat[trial.SHORT_TARGETS])
        reserved = {trial.alert_id(i) for i in (4, 8, 9, 10, 14, 15, 16, 20, 23, 25, 26, 29, 30, 31, 32)}
        self.assertFalse(any(name in statement for name in reserved for statement in repeat))
        for i in (30, 31, 32, 4):
            self.assertGreater(trial.depth(i), 0)
        for statement in groups["duplicate_deep"]:
            self.assertIn(f"[1:{LIMIT}]", statement)
        self.assertEqual(trial.depth(41), 121)
        self.assertIn(trial.alert_id(41), groups["duplicate_deep"][0])

    def test_statements_name_the_page_and_the_alerts_that_it_needs(self):
        forms = trial.statements_for("1=1", ["acme", "rare"])
        self.assertIn("LIMIT 300) a", trial.paged(forms["candidates"], 100, 3))
        self.assertTrue(trial.paged(forms["candidates"], 100, 3).endswith("LIMIT 100 OFFSET 200"))
        self.assertIn("e.tenant IN ('acme', 'rare')", forms["entries"])
        self.assertIn("WHERE TRUE", trial.statements_for("1=1", None)["entries"])
        for form in forms.values():
            self.assertIn("(SELECT * FROM alerts WHERE 1=1", form)
        self.assertEqual(trial.FORMS["candidates"], "plain")
        self.assertEqual(trial.FORMS["candidates_indexed"], "indexed")
        self.assertIn((1000, 1), trial.PAGES)

    def test_a_proposal_must_return_the_reference_rows_in_order(self):
        page = [row(3), row(2), row(1)]
        self.assertEqual(trial.compare_exact("case", page, list(page)), 3)
        for wrong in ([row(3), row(1), row(2)], page[:2], page + [row(0)], [row(3), row(2), row(1, "b")]):
            with self.assertRaises(RuntimeError):
                trial.compare_exact("case", page, wrong)

    def test_the_existing_statement_may_order_equal_times_in_another_way(self):
        every = [row(3), row(2, "a"), row(2, "b"), row(1)]
        shipped = [row(3, history=[1]), row(2, "b", history=[2])]
        self.assertEqual(trial.compare_shipped("case", shipped, every[:2], every), 1)
        with self.assertRaises(RuntimeError):
            trial.compare_shipped("case", [row(3), row(1)], every[:2], every)
        with self.assertRaises(RuntimeError):
            trial.compare_shipped("case", [row(3), row(2, "c")], every[:2], every)
        with self.assertRaises(RuntimeError):
            trial.compare_shipped("case", [row(3)], every[:2], every)
        with self.assertRaises(RuntimeError):
            trial.compare_shipped("case", [row(2, "a"), row(2, "a")], [row(2, "a"), row(2, "b")], every)

    def test_the_pool_has_the_rows_with_the_last_time_and_short_results_need_none(self):
        top = [row(9)] * (trial.DEEPEST - 1) + [row("2025-01-01T00:00:07")]
        statement = trial.pool_statement("SELECT 1", top)
        self.assertIn("update_time >= timestamp '2025-01-01T00:00:07'", statement)
        self.assertIn("update_time IS NULL", statement)
        self.assertIsNone(trial.pool_statement("SELECT 1", top[1:]))
        self.assertIsNone(trial.pool_statement("SELECT 1", top[:-1] + [row(None)]))

    def test_hot_verdicts_say_when_the_plain_database_shows_nothing(self):
        def group(plain, indexed, entries):
            return {db: {"updates": 64, "hot_updates": n}
                    for db, n in (("plain", plain), ("indexed", indexed), ("entries", entries))}

        verdicts = trial.hot_verdicts({"duplicate": group(0, 0, 0), "duplicate_repeat": group(40, 0, 44),
                                       "duplicate_deep": group(20, 5, 20), "append_busy": group(9, 9, 9)})
        self.assertEqual(set(verdicts), {"duplicate", "duplicate_repeat", "duplicate_deep"})
        self.assertTrue(verdicts["duplicate"]["indexed"].startswith("not observable"))
        self.assertEqual(verdicts["duplicate_repeat"], {"indexed": "no HOT update",
                                                        "entries": "as many HOT updates as 'plain' or more"})
        self.assertEqual(verdicts["duplicate_deep"]["indexed"], "fewer HOT updates than 'plain'")

    def test_an_entry_table_that_differs_from_the_arrays_is_refused(self):
        self.assertEqual(trial.entry_table_facts("120|120|120"), 120)
        for output in ("120|119|119", "120|120|119", "119|120|119"):
            with self.assertRaises(RuntimeError):
                trial.entry_table_facts(output)

    def test_index_names_are_read_from_every_level_of_a_plan(self):
        plan = {"Plan": {"Node Type": "Limit", "Plans": [
            {"Node Type": "Nested Loop", "Plans": [
                {"Node Type": "Index Scan", "Index Name": "lab_entry_recent"},
                {"Node Type": "Index Scan", "Index Name": "alerts_pkey"}]}]}}
        self.assertEqual(trial.index_names(plan), ["alerts_pkey", "lab_entry_recent"])
        self.assertEqual(trial.index_names({"Plan": {"Node Type": "Seq Scan"}}), [])

    def lab_sql(self, replaced_by, changed="1", check="5|5|5"):
        """A stand-in for psql: counts the changes of each database and answers the lab's queries."""
        state = {"replaced": 0, "calls": []}

        def sql(db, statement):
            state["calls"].append((db, statement))
            if statement == trial.REPLACED:
                return str(state["replaced"])
            if statement == trial.HOT:
                return "10|4"
            if statement == trial.ENTRY_CHECK:
                return check
            if "rewritten-" in statement and db == "entries":
                state["replaced"] += replaced_by
            return f"{changed}\n128\n"

        return sql, state

    def test_every_change_goes_to_the_three_databases_and_rewrites_are_counted(self):
        groups = {"append": ["UPDATE 1", "UPDATE 2"], "rewrite": ["UPDATE 'rewritten-1'"]}
        sql, state = self.lab_sql(replaced_by=1)
        wal, replaced, hot = trial.apply_changes(sql, groups)
        self.assertEqual(replaced, {"append": 0, "rewrite": 1})
        self.assertEqual(wal["append"], {db: [128, 128] for db in trial.DATABASES})
        self.assertEqual(hot["rewrite"]["indexed"], {"updates": 0, "hot_updates": 0})
        changed = [db for db, statement in state["calls"] if "RETURNING 1" in statement]
        self.assertEqual(changed[:6], ["plain", "indexed", "entries", "indexed", "entries", "plain"])

    def test_a_rewrite_that_the_trigger_does_not_count_is_refused(self):
        sql, _ = self.lab_sql(replaced_by=0)
        with self.assertRaisesRegex(RuntimeError, "replaced 0 histories, not 1"):
            trial.apply_changes(sql, {"rewrite": ["UPDATE 'rewritten-1'"]})

    def test_an_unexpected_replacement_an_unequal_table_and_a_missed_row_are_refused(self):
        sql, _ = self.lab_sql(replaced_by=1)
        with self.assertRaisesRegex(RuntimeError, "replaced 1 histories, not 0"):
            trial.apply_changes(sql, {"append": ["UPDATE 'rewritten-1'"]})
        sql, _ = self.lab_sql(replaced_by=0, check="5|5|4")
        with self.assertRaisesRegex(RuntimeError, "entry table differs"):
            trial.apply_changes(sql, {"append": ["UPDATE 1"]})
        sql, _ = self.lab_sql(replaced_by=0, changed="0")
        with self.assertRaisesRegex(RuntimeError, "exactly one alert"):
            trial.apply_changes(sql, {"append": ["UPDATE 1"]})

    def test_the_lab_needs_the_disposable_flag(self):
        with unittest.mock.patch("sys.argv", ["history_trial.py"]), self.assertRaises(SystemExit):
            with unittest.mock.patch("sys.stderr"):
                trial.main()


if __name__ == "__main__":
    unittest.main()
