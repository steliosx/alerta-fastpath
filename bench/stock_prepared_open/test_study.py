"""Offline filters for matching the executed stock query to its diagnostic equivalent."""
import json
import unittest

import prepared
from study import logged_sql


class StatementTests(unittest.TestCase):
    sql = """SELECT id FROM alerts JOIN (VALUES ('normal',7)) AS s(sev,code) ON alerts.severity=s.sev
             WHERE customer=ANY(ARRAY['east']) AND last_receive_time <= '2030-01-01'
             AND "status"='open' ORDER BY s.code ASC,last_receive_time DESC LIMIT 10 OFFSET 0"""

    def test_only_parameters_change_and_remain_in_order(self):
        statement, slots = prepared.template(self.sql, False)
        self.assertEqual(slots, ("tenant", "status"))
        self.assertEqual(statement, self.sql.replace("ARRAY['east']", "%s::text[]").replace("'open'", "%s::text"))
        fixed, fixed_slots = prepared.template(self.sql, True)
        self.assertEqual(fixed_slots, ("tenant",))
        self.assertIn('"status"=\'open\'', fixed)

    def test_refuses_unknown_or_multi_tenant_statement(self):
        with self.assertRaises(ValueError):
            prepared.template(self.sql.replace("ARRAY['east']", "ARRAY['east','west']"), False)

    def test_capture_retains_only_stock_alert_query_and_its_actual_index(self):
        raw = ""
        for statement in ("SELECT private_stuff FROM users", self.sql):
            plan = {"Query Text": statement, "Plan": {"Node Type": "Sort", "Actual Rows": 10,
                    "Shared Hit Blocks": 53, "Shared Read Blocks": 2,
                    "Plans": [{"Node Type": "Index Scan", "Index Name": "lab_open_customer"}]}}
            raw += "2026-12-03 LOG: duration: 1 ms plan:\n" + json.dumps(plan, indent=2) + "\n"
        result = logged_sql(raw)
        self.assertEqual(set(result), {"page"})
        self.assertEqual(result["page"]["plan"]["open_index"], True)
        self.assertNotIn("private_stuff", json.dumps(result))

    def test_scoped_ids_and_histogram_must_match(self):
        truth = {"ids": ["1","2"], "severityCounts":{"normal": 2}}
        self.assertTrue(prepared.outcome([("1",),("2",)], "page", truth))
        self.assertFalse(prepared.outcome([("2",),("1",)], "page", truth))
        self.assertTrue(prepared.outcome([("normal",2)], "count", truth))
        self.assertFalse(prepared.outcome([("normal",3)], "count", truth))
