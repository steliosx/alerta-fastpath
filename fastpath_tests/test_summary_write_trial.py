"""Exercise the write trial's scripts, its log reader and its verdicts without a server."""

import re
import unittest
import unittest.mock

from bench import summary_trial
from bench import summary_write_trial as trial


def line(client, number, micros, script):
    return f"{client} {number} {micros} {script} 1764730000 {number:06}"


def log(clients, transactions, script=lambda client, number: 0 if number % 5 else 1, micros=lambda c, n: 1000 + n):
    return "\n".join(line(c, n, micros(c, n), script(c, n)) for c in range(clients) for n in range(1, transactions + 1))


def statement(script, **values):
    """The SQL of a pgbench script after pgbench has put the numbers in, with single spaces."""
    text = "\n".join(part for part in script.splitlines() if not part.startswith("\\"))
    for name, value in values.items():
        text = text.replace(f":{name}", str(value))
    return " ".join(text.rstrip().rstrip(";").split())


def joined(sql):
    """A statement of the summary trial with its fixed ids written as pgbench must build them."""
    sql = re.sub(r"md5\('desk-(\d+)'\)", r"md5('desk-' || \1)", sql)
    sql = re.sub(r"md5\('append-(\d+)-(\d+)'\)", r"md5('append-' || \1 || '-' || \2)", sql)
    return " ".join(sql.split())


class SummaryWriteTrialTests(unittest.TestCase):
    def test_the_scripts_are_the_statements_of_the_summary_trial(self):
        self.assertEqual(statement(trial.DUPLICATE, i=7), joined(summary_trial.duplicate_sql(7)))
        self.assertEqual(statement(trial.APPEND, i=7, step=31), joined(summary_trial.append_sql(7, 31, "severity")))
        for script in trial.SCRIPTS.values():
            self.assertTrue(script.startswith("\\set i random(1, :rows)\n"))
            self.assertEqual(script.count(";"), 1)
            # No quoted text has a variable in it, so the scripts do not depend on how pgbench reads quotes.
            for quoted in re.findall(r"'[^']*'", script):
                self.assertNotRegex(quoted, r":[a-z]")
        self.assertEqual(list(trial.SCRIPTS), list(trial.WEIGHTS))

    def test_the_percentile_is_the_nearest_rank(self):
        values = list(range(1, 101))
        self.assertEqual(trial.percentile(values, 0.50), 50)
        self.assertEqual(trial.percentile(values, 0.95), 95)
        self.assertEqual(trial.percentile([5, 1, 9], 0.95), 9)
        self.assertEqual(trial.percentile([5, 1, 9], 0.50), 5)
        self.assertEqual(trial.percentile([4], 0.95), 4)
        facts = trial.latency_facts([1000, 2000, 3000, 4000])
        self.assertEqual(facts, {"commits": 4, "p50_ms": 2.0, "p95_ms": 4.0, "mean_ms": 2.5})

    def test_the_log_is_read_by_script_and_must_be_complete(self):
        by_script = trial.parse_log(log(4, 10), 4, 10)
        self.assertEqual({script: len(values) for script, values in by_script.items()}, {0: 32, 1: 8})
        with self.assertRaisesRegex(RuntimeError, "does not have 10 commits"):
            trial.parse_log(log(4, 9), 4, 10)
        with self.assertRaisesRegex(RuntimeError, "does not have 10 commits"):
            trial.parse_log(log(3, 10), 4, 10)
        with self.assertRaisesRegex(RuntimeError, "does not have 10 commits"):
            trial.parse_log("", 4, 10)
        for bad in ("0 3 failed 0 1764730000 000003", "0 3 skipped 0 1764730000 000003 5217",
                    "0 3 1200 0 1764730000 000003 0", "0 3 1200 0 1764730000"):
            with self.assertRaisesRegex(RuntimeError, "Unexpected line"):
                trial.parse_log(log(1, 3) + "\n" + bad, 1, 4)

    def test_a_line_that_replaces_another_line_of_its_client_is_refused(self):
        lines = log(2, 6).splitlines()
        self.assertEqual(lines[2].split()[3], lines[3].split()[3])  # same client, same script
        refused = "each transaction number of each client exactly one time"
        with self.assertRaisesRegex(RuntimeError, refused):
            trial.parse_log("\n".join(lines[:3] + [lines[2]] + lines[4:]), 2, 6)
        with self.assertRaisesRegex(RuntimeError, refused):  # a gap
            trial.parse_log("\n".join(lines[:5] + [line(0, 9, 1009, 0)] + lines[6:]), 2, 6)
        with self.assertRaisesRegex(RuntimeError, refused):  # one client is moved by one
            trial.parse_log("\n".join(lines[:6] + [line(1, n, 1000 + n, 0) for n in range(0, 6)]), 2, 6)
        with self.assertRaisesRegex(RuntimeError, refused):  # all clients are moved down by one
            trial.parse_log("\n".join(line(c, n, 1000, 0) for c in range(2) for n in range(0, 6)), 2, 6)
        with self.assertRaisesRegex(RuntimeError, refused):  # all clients are moved up by one
            trial.parse_log("\n".join(line(c, n, 1000, 0) for c in range(2) for n in range(2, 8)), 2, 6)
        self.assertEqual(len(trial.parse_log("\n".join(reversed(lines)), 2, 6)[0]), 10)

    def test_an_arm_counts_only_if_every_commit_is_in_the_database(self):
        by_script = trial.parse_log(log(4, 10), 4, 10)
        before = {"duplicates": 100, "appended": 0, "longest": 5}
        good = {"duplicates": 140, "appended": 8, "longest": 7}
        self.assertEqual(trial.verify_arm("arm", before, good, by_script, 40), {"duplicate": 32, "append": 8})
        with self.assertRaisesRegex(RuntimeError, "grew by 39, not by 40"):
            trial.verify_arm("arm", before, dict(good, duplicates=139), by_script, 40)
        # The numbers of the two scripts exchanged, or one entry lost.
        with self.assertRaisesRegex(RuntimeError, "32 appended entries for 8 append commits"):
            trial.verify_arm("arm", before, dict(good, appended=32), by_script, 40)
        with self.assertRaisesRegex(RuntimeError, "reached the limit"):
            trial.verify_arm("arm", before, dict(good, longest=trial.HISTORY_LIMIT), by_script, 40)
        with self.assertRaisesRegex(RuntimeError, "script numbers"):
            trial.verify_arm("arm", before, good, {0: [1] * 40}, 40)
        with self.assertRaisesRegex(RuntimeError, "script numbers"):
            trial.verify_arm("arm", before, good, {1: [1] * 32, 2: [1] * 8}, 40)

    def lab(self, rows=1000, clients=2, transactions=10, lost=None, table="{rows}|{rows}|{rows}", slow=0):
        """Stand-ins for psql, createdb, dropdb and pgbench that keep the numbers of each database."""
        state = {"dbs": {}, "dropped": [], "pgbench": [], "sql": []}

        def clone(arm, name):
            state["dbs"][name] = {"arm": arm, "duplicates": 500, "appended": 0, "lsn": 0}

        def drop(name):
            state["dropped"].append(name)

        def sql(db, text):
            state["sql"].append((db, text))
            numbers = state["dbs"][db]
            if text == trial.STATE:
                return f"{numbers['duplicates']}|{numbers['appended']}|9|0/{numbers['lsn']:X}"
            if text == trial.COUNT_CHECK:
                return table.format(rows=rows)
            if text.startswith("SELECT pg_wal_lsn_diff"):
                return str(numbers["lsn"])
            return ""

        def pgbench(name, mode, seed):
            state["pgbench"].append((name, mode, seed))
            numbers = state["dbs"][name]
            text = log(clients, transactions,
                       micros=lambda c, n: 1000 + n + (slow if numbers["arm"] == "counted" else 0))
            numbers["duplicates"] += clients * transactions - (1 if lost == name else 0)
            numbers["appended"] += clients * transactions // 5
            numbers["lsn"] += 4096
            return text

        return state, dict(sql=sql, clone=clone, drop=drop, pgbench=pgbench)

    def test_every_arm_starts_from_a_new_clone_in_a_balanced_order(self):
        state, tools = self.lab(slow=500)
        report = trial.run_write_trial(tools["sql"], tools["clone"], tools["drop"], tools["pgbench"],
                                       rows=1000, clients=2, transactions=10, repetitions=2)
        names = [name for name, _, _ in state["pgbench"]]
        self.assertEqual(len(names), 2 * len(trial.COMMIT_MODES) * len(trial.ORDER))
        self.assertEqual(len(set(names)), len(names))
        self.assertEqual(state["dropped"], names)
        self.assertEqual([state["dbs"][name]["arm"] for name in names[:4]], ["plain", "counted", "counted", "plain"])
        self.assertEqual([mode for _, mode, _ in state["pgbench"][:8]], ["on"] * 4 + ["off"] * 4)
        seeds = [seed for _, _, seed in state["pgbench"]]
        self.assertEqual([len(set(seeds[n:n + 4])) for n in range(0, len(seeds), 4)], [1, 1, 1, 1])
        self.assertEqual(len(set(seeds)), 4)
        self.assertEqual([run["seed"] for run in report["runs"]], seeds)
        checkpoints = [db for db, text in state["sql"] if text == "CHECKPOINT"]
        self.assertEqual(checkpoints, names)
        self.assertEqual(len(report["runs"]), len(names))
        run = report["runs"][1]
        self.assertEqual((run["arm"], run["commits"], run["wal_bytes"]), ("counted", {"duplicate": 16, "append": 4}, 4096))
        cell = report["summary"]["off"]["append"]
        self.assertEqual(cell["plain"]["runs"], 4)
        self.assertEqual(cell["counted"]["runs"], 4)
        self.assertAlmostEqual(cell["counted"]["median_p50_ms"] - cell["plain"]["median_p50_ms"], 0.5)
        self.assertGreater(cell["counted_over_plain_p95"], 1)
        self.assertNotIn("p99", trial.json.dumps(report))

    def test_a_lost_commit_or_a_wrong_count_table_stops_the_trial_and_drops_the_clone(self):
        state, tools = self.lab(lost="r0_on_1_counted")
        with self.assertRaisesRegex(RuntimeError, "r0_on_1_counted: duplicate_count grew by 19, not by 20"):
            trial.run_write_trial(tools["sql"], tools["clone"], tools["drop"], tools["pgbench"],
                                  rows=1000, clients=2, transactions=10, repetitions=1)
        self.assertEqual(state["dropped"], ["r0_on_0_plain", "r0_on_1_counted"])
        state, tools = self.lab(table="{rows}|{rows}|999")
        with self.assertRaisesRegex(RuntimeError, "differ from a recount"):
            trial.run_write_trial(tools["sql"], tools["clone"], tools["drop"], tools["pgbench"],
                                  rows=1000, clients=2, transactions=10, repetitions=1)
        self.assertEqual(state["dropped"], ["r0_on_0_plain", "r0_on_1_counted"])

    def test_the_server_keeps_page_images_and_has_room_for_the_clients(self):
        import inspect
        text = inspect.getsource(trial.lab)
        self.assertIn("max_connections={args.clients + 8}", text)
        self.assertNotIn("full_page_writes", text)
        self.assertNotIn("fsync", text)
        self.assertIn('"PGOPTIONS": f"-c synchronous_commit={mode}"', text)
        self.assertIn('f"--random-seed={seed}", "-n"', text)
        self.assertIn("harness=source_identity(ROOT, ROOT, None)", text)
        self.assertIn('"stat", "-f", "-c", "%T"', text)
        self.assertIn("cluster_filesystem", inspect.getsource(trial.run_write_trial))

    def test_the_lab_needs_the_disposable_flag(self):
        with unittest.mock.patch("sys.argv", ["summary_write_trial.py"]), self.assertRaises(SystemExit):
            with unittest.mock.patch("sys.stderr"):
                trial.main()


if __name__ == "__main__":
    unittest.main()
