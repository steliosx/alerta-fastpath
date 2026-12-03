"""Exercise the history trial's verdicts and the models of its two proposals without a server."""

import random
import unittest
import unittest.mock

from bench import history_trial as trial

LIMIT = trial.HISTORY_LIMIT
STORED_INFINITY = float("inf")  # A real stored time; an entry without a time is None and sorts before it


def rank(time):
    """The place of an entry time in PostgreSQL's descending order: no time, then 'infinity', then the rest."""
    return (0, 0) if time is None else (1, -time)


def ordered(alerts):
    """Every entry of the limited arrays as (time, alert, position), in the reference order."""
    rows = [(time, alert, position) for alert, history in alerts.items()
            for position, time in enumerate(history[:LIMIT], 1)]
    return sorted(rows, key=lambda row: (rank(row[0]), row[1], row[2]))


def alert_order(history):
    """trial.ALERT_ORDER without the id: (untimed DESC, latest DESC NULLS LAST) of one limited array."""
    times = history[:LIMIT]
    untimed = any(time is None for time in times)
    if untimed:
        latest = STORED_INFINITY  # The function's constant for every alert of this group
    else:
        latest = max(times, default=None)
    return (0 if untimed else 1, (1, 0) if latest is None else (0, -latest))


def candidates(alerts, needed, order=alert_order):
    """The proposal: the first alerts in the order of their own first entry, then only their entries."""
    first = sorted(alerts, key=lambda alert: (order(alerts[alert]), alert))
    return ordered({alert: alerts[alert] for alert in first[:needed]})


def flag_then_newest_real_time(history):
    """The plain idea that is incorrect: a flag for 'has an entry without a time', then the newest real time."""
    times = [time for time in history[:LIMIT] if time is not None]
    untimed = len(times) != len(history[:LIMIT])
    return (0 if untimed else 1, (1, 0) if not times else (0, -max(times)))


def random_alerts(rng, count):
    """Few distinct times, so that equal times are common; entries without a time and with 'infinity'."""
    def time():
        draw = rng.random()
        return None if draw < 0.04 else STORED_INFINITY if draw < 0.08 else rng.randrange(12)

    return {f"alert-{n:03}": [time() for _ in range(rng.choice((0, 0, 1, 2, 5, 9)))] for n in range(count)}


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

    def test_alerts_without_a_time_are_ordered_by_id_alone_and_infinity_comes_after_them(self):
        # Both alerts have an entry without a time; the one with the larger id has the newer real time.
        alerts = {"a": [None, 1], "b": [None, 9], "c": [STORED_INFINITY], "d": [7]}
        every = ordered(alerts)
        self.assertEqual([row[:2] for row in every[:3]], [(None, "a"), (None, "b"), (STORED_INFINITY, "c")])
        for needed in range(1, 5):
            self.assertEqual(candidates(alerts, needed)[:needed], every[:needed])
        self.assertNotEqual(candidates(alerts, 1, order=flag_then_newest_real_time)[:1], every[:1])
        # One key for both (the first version of the trial) puts 'infinity' at the place of no time.
        merged = lambda history: (0, alert_order(history)[1])
        late = {"a": [STORED_INFINITY], "b": [None]}
        self.assertNotEqual(candidates(late, 1, order=merged)[:1], ordered(late)[:1])
        self.assertEqual(candidates(late, 1)[:1], ordered(late)[:1])

    def test_the_sql_order_has_the_two_keys_of_the_model_in_both_indexes(self):
        self.assertEqual(trial.ALERT_ORDER,
                         "lab_history_untimed(history) DESC, lab_history_latest(history) DESC NULLS LAST, id")
        self.assertEqual(trial.LATEST_INDEXES.count(trial.ALERT_ORDER), 2)
        self.assertIn(f"ORDER BY {trial.ALERT_ORDER} LIMIT", trial.CANDIDATES)
        self.assertIn("COALESCE(bool_or(h.update_time IS NULL), false)", trial.LATEST)
        self.assertIn("THEN 'infinity'::timestamp ELSE max(h.update_time)", trial.LATEST)
        self.assertEqual(trial.LATEST.count(f"unnest($1[1:{LIMIT}])"), 2)

    def test_the_fixture_has_ties_without_a_time_and_with_a_time_across_page_ends(self):
        entries = sorted((rank(trial.fixture_time(i, j)), i, j) for i in range(1, 1001)
                         for j in range(1, min(trial.depth(i) or 0, LIMIT) + 1))
        times = [entry[0] for entry in entries]
        untimed = times.count((0, 0))
        self.assertEqual(untimed, 29)
        self.assertEqual(times[untimed], rank(STORED_INFINITY))
        self.assertEqual(times.count(rank(STORED_INFINITY)), 1)
        holders = {i for kind, i, _ in entries if kind == (0, 0)}
        self.assertEqual(len(holders), 5)
        self.assertEqual(sum(any(trial.fixture_time(i, j) is not None for j in range(1, trial.depth(i) + 1))
                             for i in holders), 4)
        ends = sorted({(page - 1) * size for size, page in trial.PAGES} | {page * size for size, page in trial.PAGES})
        crossed = [end for end in ends if end and times[end - 1] == times[end]]
        self.assertIn(10, crossed)  # Inside the entries without a time
        self.assertTrue(any(end > untimed for end in crossed), crossed)  # Inside equal real times
        fixture = trial.fixture_sql(1000)
        self.assertIn("i % 211 = 53 AND i < 1000 AND j <= 6 THEN NULL", fixture)
        self.assertIn("i = 59 AND j = 1 THEN 'infinity'", fixture)
        self.assertIn("(i / 5 - j - CASE WHEN j % 7 = 0 THEN 140 ELSE 0 END)", fixture)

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
        for text in ("'rare'", "'acme'", "'other'", "generate_series(1, 1000)"):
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
        self.assertIn(trial.alert_id(41), groups["duplicate_trim"][0])
        self.assertIn(trial.alert_id(41), groups["duplicate_deep"][0])

    def test_the_trim_group_is_the_first_write_of_each_long_history(self):
        for rows in trial.SIZES:
            targets = trial.duplicate_targets(rows)
            deep = targets["duplicate_trim"]
            self.assertEqual(len(deep), trial.DEEP_TARGETS)
            self.assertEqual(len(set(deep)), len(deep))
            self.assertTrue(all(trial.depth(i) > LIMIT for i in deep))
            self.assertEqual(set(targets["duplicate_deep"]), set(deep))
            self.assertEqual(len(targets["duplicate_deep"]), trial.DEEP_DUPLICATES)
            groups = trial.changes(rows)
            names = list(groups)
            self.assertLess(names.index("duplicate_trim"), names.index("duplicate_deep"))
            earlier = [s for name in names[:names.index("duplicate_trim")] for s in groups[name]]
            other = [s for name in ("duplicate_repeat", "rewrite") for s in groups[name]]
            for i in deep:
                self.assertFalse(any(trial.alert_id(i) in s for s in earlier + other), i)
            self.assertEqual(groups["duplicate_trim"], [trial.duplicate_sql(i) for i in deep])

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
        page = [row(3), row(2, "a")]
        self.assertEqual(trial.compare_shipped("case", {"rows": [row(3), row(2, "b")], "foreign": 0}, page), 1)
        self.assertEqual(trial.compare_shipped("case", {"rows": list(page), "foreign": 0}, page), 0)
        nothing = [row(None, "a"), row(None, "b")]
        self.assertEqual(trial.compare_shipped("case", {"rows": nothing[::-1], "foreign": 0}, nothing), 2)
        with self.assertRaisesRegex(RuntimeError, "entry times differ"):
            trial.compare_shipped("case", {"rows": [row(3), row(1)], "foreign": 0}, page)
        with self.assertRaisesRegex(RuntimeError, "entry times differ"):
            trial.compare_shipped("case", {"rows": [row(3)], "foreign": 0}, page)
        with self.assertRaisesRegex(RuntimeError, "returned 1 rows that the reference does not have"):
            trial.compare_shipped("case", {"rows": [row(3), row(2, "c")], "foreign": 1}, page)

    def test_the_server_check_runs_the_page_one_time_and_bounds_the_reference_by_the_page(self):
        statement = trial.shipped_check("SHIPPED LIMIT 10 OFFSET 0", "ORDERED")
        self.assertEqual(statement.count("SHIPPED"), 1)
        self.assertIn("WITH page AS MATERIALIZED", statement)
        self.assertIn("to_jsonb(s) - 'history'", statement)
        self.assertIn("EXCEPT ALL", statement)
        self.assertIn("o.update_time IS NULL", statement)
        self.assertIn("o.update_time >= (SELECT min((j->>'update_time')::timestamp) FROM page)", statement)
        self.assertIn("jsonb_agg(j ORDER BY n)", statement)
        forms = trial.statements_for("1=1", None)
        self.assertIn("a.id DESC, h.ordinality DESC", forms["reversed"])
        self.assertEqual(forms["reversed"].replace("a.id DESC, h.ordinality DESC", "a.id, h.ordinality"),
                         forms["ordered"])

    def control_check(self, **wrong):
        """A stand-in for the server: answers the four statements of oracle_controls() by their shape."""
        page = [row(None, f"a{n}") for n in range(10)]
        swapped = page[::-1]

        def check(statement):
            first = statement.split("AS s)")[0]
            if "UNION ALL" in first and "OFFSET 1000" in first:
                rows = page[:9] + [row(None, "low")] if wrong.get("older") else page[:9] + [row(1, "low")]
                return {"rows": rows, "foreign": 0}
            if "UNION ALL" in first:
                return {"rows": page + page[:1], "foreign": wrong.get("twice", 1)}
            if "a.id DESC" in first:
                return {"rows": page if wrong.get("no_tie") else swapped, "foreign": wrong.get("legal", 0)}
            return {"rows": page, "foreign": wrong.get("reference", 0)}

        return check

    def test_the_controls_accept_a_legal_page_and_refuse_two_illegal_ones(self):
        forms = trial.statements_for("1=1", None)
        facts = trial.oracle_controls(self.control_check(), forms)
        self.assertEqual(facts, {"page_size": 10, "legal_page_rows_in_another_tie_order": 10,
                                 "repeated_row_refused": True, "older_row_refused": True})
        for wrong, text in (({"reference": 1}, "refused the reference page"),
                            ({"legal": 1}, "does not have"),
                            ({"no_tie": True}, "no tie across the end"),
                            ({"twice": 0}, "gave 0 foreign rows"),
                            ({"older": True}, "below the cutoff was accepted")):
            with self.assertRaisesRegex(RuntimeError, text):
                trial.oracle_controls(self.control_check(**wrong), forms)

    def test_hot_verdicts_say_when_the_plain_database_shows_nothing(self):
        def group(plain, indexed, entries):
            return {db: {"updates": 64, "hot_updates": n}
                    for db, n in (("plain", plain), ("indexed", indexed), ("entries", entries))}

        verdicts = trial.hot_verdicts({"duplicate": group(0, 0, 0), "duplicate_repeat": group(40, 0, 44),
                                       "duplicate_deep": group(20, 5, 20), "duplicate_trim": group(3, 0, 3),
                                       "append_busy": group(9, 9, 9)})
        self.assertEqual(set(verdicts), {"duplicate", "duplicate_repeat", "duplicate_deep", "duplicate_trim"})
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

    def lab_sql(self, replaced_by, changed="1", check="5|5|5", lost_updates=0):
        """A stand-in for psql: counts the changes of each database and answers the lab's queries."""
        state = {"replaced": 0, "calls": [], "updates": {db: 10 for db in trial.DATABASES}}

        def sql(db, statement):
            state["calls"].append((db, statement))
            if statement == trial.REPLACED:
                return str(state["replaced"])
            if statement == trial.HOT:
                return f"{state['updates'][db]}|4"
            if statement == trial.ENTRY_CHECK:
                return check
            if "rewritten-" in statement and db == "entries":
                state["replaced"] += replaced_by
            if "UPDATE" in statement:
                state["updates"][db] += 1 - (lost_updates if db == "indexed" else 0)
            return f"{changed}\n128\n"

        return sql, state

    def test_every_change_goes_to_the_three_databases_and_rewrites_are_counted(self):
        groups = {"append": ["UPDATE 1", "UPDATE 2"], "rewrite": ["UPDATE 'rewritten-1'"]}
        sql, state = self.lab_sql(replaced_by=1)
        wal, replaced, hot = trial.apply_changes(sql, groups)
        self.assertEqual(replaced, {"append": 0, "rewrite": 1})
        self.assertEqual(wal["append"], {db: [128, 128] for db in trial.DATABASES})
        self.assertEqual(hot["rewrite"]["indexed"], {"updates": 1, "hot_updates": 0})
        self.assertEqual(hot["append"]["plain"], {"updates": 2, "hot_updates": 0})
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

    def test_updates_that_postgresql_did_not_count_and_other_statements_are_told_apart(self):
        sql, _ = self.lab_sql(replaced_by=0, lost_updates=1)
        with self.assertRaisesRegex(RuntimeError, "counted 0 updates of alerts in indexed, not the 1 UPDATE"):
            trial.apply_changes(sql, {"append": ["UPDATE 1"]})
        sql, _ = self.lab_sql(replaced_by=0)
        with self.assertRaisesRegex(RuntimeError, "counted 1 updates of alerts in plain, not the 0 UPDATE"):
            trial.apply_changes(sql, {"mixed": ["\n   DELETE FROM alerts -- UPDATE"]})
        counted = [sum(s.lstrip().upper().startswith("UPDATE") for s in group)
                   for group in trial.changes(1000).values()]
        self.assertEqual(counted, [64, 64, 120, 3, 7, 24, 48, 64, 3])

    def test_the_report_names_both_commits_and_the_gates(self):
        import inspect
        text = inspect.getsource(trial.lab) + inspect.getsource(trial.run_history_trial)
        for part in ("schema=2", "sql_source=identity", "harness=source_identity(ROOT, ROOT, None)",
                     '"adoption_gates"', '"duplicate_groups"'):
            self.assertIn(part, text)

    def test_the_lab_needs_the_disposable_flag(self):
        with unittest.mock.patch("sys.argv", ["history_trial.py"]), self.assertRaises(SystemExit):
            with unittest.mock.patch("sys.stderr"):
                trial.main()


if __name__ == "__main__":
    unittest.main()
