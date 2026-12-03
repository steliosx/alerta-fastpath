"""Offline regression tests for the isolated PostgreSQL plan qualification."""

import json
from pathlib import Path
import subprocess
import sys
import unittest

from bench import ack_metadata_scale as trial


class AckScaleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raw = subprocess.check_output([sys.executable, "-I", "-B", trial.__file__, "--capture", trial.ROOT], text=True)
        cls.raw = json.loads(raw)
        cls.statements = trial.qualify_statements(cls.raw)

    def test_captures_backend_writes_prefix_guard_and_feature_off_path(self):
        self.assertEqual(set(self.raw), {"guard", "tag_update", "attr_update"})
        self.assertIn("id LIKE %(prefix)s AND id <> %(id)s", self.raw["guard"])
        self.assertIn("RETURNING *", self.raw["tag_update"])
        self.assertIn("RETURNING attributes", self.raw["attr_update"])
        self.assertIn("SELECT id, tags, attributes FROM alerts WHERE id=$1 OR id LIKE $2",
                      self.statements["legacy_read"])
        for name, lower_check in (("bounded_pattern", "id ~>=~ $1"), ("bounded_primary_c", "id >= $1")):
            self.assertIn(lower_check, self.statements[name])
            self.assertIn("AND id LIKE $2 AND id <> $1", self.statements[name])

    def test_refuses_unreviewed_predicate_drift(self):
        raw = dict(self.raw)
        raw["tag_update"] = raw["tag_update"].replace("OR id LIKE", "AND id LIKE")
        with self.assertRaisesRegex(ValueError, "different predicates"):
            trial.qualify_statements(raw)
        raw = dict(self.raw)
        raw["guard"] = raw["guard"].replace("id <>", "id !=")
        with self.assertRaisesRegex(ValueError, "prefix check changed"):
            trial.qualify_statements(raw)

    def test_bytewise_bounds_cover_every_suffix_for_each_final_hex_digit(self):
        for ch in "0123456789abcdef":
            prefix = trial.MISSING[:-1] + ch
            lower, pattern, _, _, _, upper = trial.params(prefix)
            self.assertEqual(pattern, prefix + "%")
            for tail in ["", *trial.LEGACY_SUFFIXES, "Å", "a\u0301", "\U0010ffff\U0010ffff"]:
                self.assertLessEqual(lower.encode(), (prefix + tail).encode())
                self.assertLess((prefix + tail).encode(), upper.encode())
            self.assertFalse(upper.startswith(prefix))
        for invalid in ("prefix", trial.MISSING.upper(), trial.MISSING[:-1] + "_"):
            with self.assertRaises(ValueError):
                trial.params(invalid)

    def test_cross_tenant_longer_or_missing_rows_fail_closed(self):
        cases = trial.scenarios()
        self.assertTrue(cases["eligible"][1])
        self.assertTrue(cases["eligible_scoped"][1])
        for key in ("missing", "foreign_customer", "null_tags", "null_attributes", "stale_metadata",
                    "cross_tenant_prefix", "only_longer"):
            self.assertFalse(cases[key][1])
        args, _, matches = cases["cross_tenant_prefix"]
        self.assertEqual(set(matches), {args[0], *(args[0] + suffix for suffix in trial.LEGACY_SUFFIXES)})
        self.assertEqual(cases["only_longer"][2], [trial.ORPHAN + "-legacy"])
        self.assertEqual(len(set(k[0][0] for k in cases.values())), 7)

    def test_reads_nested_buffers_without_inventing_write_measurements(self):
        plan = [{"Plan": {"Node Type": "Result", "Shared Hit Blocks": 21, "Shared Read Blocks": 1,
                          "Plans": [{"Node Type": "Seq Scan", "Rows Removed by Filter": 99},
                                    {"Node Type": "Bitmap Index Scan", "Index Name": "test_idx"}]}}]
        facts = trial.plan_facts([(plan,)])
        self.assertEqual(facts["shared_hit_blocks"], 21)
        self.assertEqual(facts["scans"][0]["Rows Removed by Filter"], 99)
        self.assertEqual(facts["scans"][1]["Index Name"], "test_idx")
        self.assertIsNone(trial.plan_facts([([{"Plan": {"Node Type": "ModifyTable"}}],)])["shared_read_blocks"])

    def test_verifies_forced_plan_mode_instead_of_accepting_empty_counters(self):
        custom = {"guard": {"custom": 8, "generic": 0}}
        both = {"guard": {"custom": 8, "generic": 9}}
        trial.verify_mode("force_custom_plan", custom, {}, ["guard"])
        trial.verify_mode("force_generic_plan", both, custom, ["guard"])
        with self.assertRaises(ValueError):
            trial.verify_mode("force_generic_plan", custom, custom, ["guard"])
        with self.assertRaises(ValueError):
            trial.verify_mode("force_custom_plan", both, {}, ["guard"])


if __name__ == "__main__":
    unittest.main()
