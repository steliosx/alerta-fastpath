"""Audit the stored matched layouts, number of HTTP samples, plans and prepared bindings."""
import gzip
import json
from pathlib import Path
import unittest

from summarize import summarize


class ResultsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raw = Path(__file__).resolve().parents[1] / "results" / "2026-12-03-stock-prepared-open.json.gz"
        with gzip.open(raw, "rt") as stream:
            cls.data = json.load(stream)
        cls.summary = summarize(cls.data)

    def test_http_visits_match_and_all_scoped_results_are_identical(self):
        total = 0
        for p in self.data["populations"]:
            self.assertEqual([v["indexed"] for v in p["visits"]], [False, True, True, False])
            hashes = {}
            for v in p["visits"]:
                for d in v["transport"].values():
                    for case, result in d["reads"].items():
                        self.assertEqual(hashes.setdefault(case, result["body_sha256"]), result["body_sha256"])
                        self.assertEqual(len(result["ms"]), 10)
                        total += len(result["ms"])
            self.assertEqual(p["oracles"]["none/open/page"]["ids"], [])
            self.assertEqual(p["oracles"]["none/open/count"]["total"], 0)
        self.assertEqual(total, 1280)

    def test_stock_plans_do_not_change_when_pooling(self):
        for p in self.summary["populations"].values():
            for key, result in p["http"].items():
                route, case = key.split("/", 1)
                if route == "direct":
                    for layout in ("existing", "partial"):
                        other = p["http"]["transaction/" + case][layout]
                        self.assertEqual(result[layout]["partial_index_plan"], other["partial_index_plan"])
            for plan in p["http"]["transaction/east/closed/page"]["partial"]["partial_index_plan"].values():
                self.assertFalse(plan)

    def test_prepared_negative_and_reassignment_controls(self):
        for p in self.summary["populations"].values():
            moved = p["reassignment"]
            self.assertEqual(moved["first_backend"], moved["pinned_by_second_client"])
            self.assertNotEqual(moved["first_backend"], moved["second_backend"])
            for route in ("direct", "transaction"):
                for method in ("page", "count"):
                    d = p["prepared"]
                    generic = d[f"{route}/{method}/force_generic_plan/bound-open-first"]
                    custom = d[f"{route}/{method}/force_custom_plan/bound-open-first"]
                    self.assertEqual(generic["after_eight"], [8, 0])
                    self.assertEqual(custom["after_eight"], [0, 8])
                    self.assertFalse(generic["measured"]["east/open"]["partial_index"])
                    self.assertTrue(custom["measured"]["east/open"]["partial_index"])
                    fixed = d[f"{route}/{method}/force_generic_plan/literal-open"]
                    self.assertTrue(fixed["measured"]["east/open"]["partial_index"])
