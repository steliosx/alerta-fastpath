"""Offline checks for the HTTP comparison, including its eligibility and result gates."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from bench import history_projection_http as trial


def history_row(i, tenant):
    return {"id": f"id-{i}", "resource": f"r-{i}", "value": "1", "customer": tenant,
            "updateTime": "2025-01-01T00:00:01Z", "service": ["synthetic"]}


def encode(rows):
    return json.dumps({"status": "ok", "total": len(rows), "history": rows}).encode()


class ProjectionTests(unittest.TestCase):
    def test_removal_needs_one_known_projection(self):
        sql = f"SELECT {trial.PROJECTION} FROM alerts, unnest(history[1:100]) h ORDER BY update_time DESC"
        self.assertEqual(trial.remove_projection(sql), sql.replace("customer, history, h.*", "customer, h.*"))
        for invalid in (sql.replace("h.*", "*"), sql + sql):
            with self.assertRaises(ValueError):
                trial.remove_projection(invalid)

    def test_only_export_changes_and_actual_sql_matches(self):
        with tempfile.TemporaryDirectory() as directory:
            lab = Path(directory)
            source, actual = trial.prepare_sources(lab, "HEAD")
            self.assertEqual(len(source), 40)
            for role in trial.ROLES:
                self.assertIn("unnest(history[1:100])", actual[role])
                self.assertIn(trial.PROJECTION, actual[role])
            shipped = lab / "shipped" / "alerta"
            changed = [path.relative_to(shipped) for path in shipped.rglob("*.py")
                       if path.read_bytes() != (lab / "projected" / "alerta" / path.relative_to(shipped)).read_bytes()]
            self.assertEqual(changed, [trial.BACKEND.relative_to("alerta")])

    def test_fixture_keeps_shape_and_unique_times_at_supported_sizes(self):
        for n in (1000, 100000):
            sql = trial.unique_fixture(n)
            self.assertIn("i = 53 AND j = 2 THEN NULL", sql)
            self.assertIn("128*i+j", sql)
            self.assertIn("i % 41 = 0 THEN 121", sql)
            self.assertLess(128*n + 121, 60*1_000_000)
        with self.assertRaises(ValueError):
            trial.unique_fixture(100001)

    def test_source_response_or_tenant_mismatch_is_refused(self):
        acme = history_row(1, "acme")
        other = history_row(2, "other")
        wanted = [(row["resource"], row["value"], row["id"]) for row in (acme, other)]
        trial.validate_body(encode([acme, other]), "admin", wanted)
        trial.validate_body(encode([acme]), "acme", wanted[:1])
        for rows, role, expected in (([other, acme], "admin", wanted),
                                     ([acme, other], "acme", wanted), ([acme], "admin", wanted[:1])):
            with self.assertRaises(ValueError):
                trial.validate_body(encode(rows), role, expected)

    def test_ab_order_and_wire_drift_detection(self):
        expected = [history_row(1, "acme"), history_row(2, "other")]
        calls = []
        change = False
        def request(port, path, key=None):
            if key is None:
                return 401, b"denied", 0
            calls.append((port, key))
            rows = expected if key == "a" else expected[:1]
            raw = encode(rows)
            if change and len(calls) > 4:
                raw += b" "
            return 200, raw, len(calls)

        def sql(query):
            if "octet_length" in query:
                return "300"
            rows = expected if "adminpage" in query else expected[:1]
            return "\n".join(json.dumps([r["resource"], r["value"], r["id"]]) for r in rows)

        args = dict(ports={"shipped": 1, "projected": 2}, keys={"admin": "a", "acme": "b"},
                    sql=sql, queries={"admin": "adminpage", "acme": "acmepage"}, pairs=2)
        with patch.object(trial, "wire_request", request), patch.object(trial, "CASES", [("admin", 2), ("acme", 1)]):
            result = trial.measure(**args)
            self.assertEqual(calls[4:], [(1, "a"), (2, "a"), (2, "b"), (1, "b"),
                                         (1, "b"), (2, "b"), (2, "a"), (1, "a")])
            self.assertEqual(result["admin/2"]["pg_datarow_bytes_removed"], 300)
            self.assertEqual(len(result["acme/1"]["projected"]["samples_ms"]), 2)
            calls.clear()
            change = True
            with self.assertRaisesRegex(ValueError, "changed during measurement"):
                trial.measure(**args)

    def test_nearest_rank_tails_require_enough_samples(self):
        self.assertIsNone(trial.timings([1, 2, 3])["p95_ms"])
        self.assertEqual(trial.timings(list(range(1, 21)))["p95_ms"], 19)
        self.assertIsNone(trial.timings(list(range(1, 21)))["p99_ms"])
        self.assertEqual(trial.timings(list(range(1, 101)))["p99_ms"], 99)


if __name__ == "__main__":
    unittest.main()
