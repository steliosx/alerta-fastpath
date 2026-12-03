"""Offline checks of the service-label trial's predicate, reference and disposable export."""

import ast
import hashlib
import importlib
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(ROOT / "bench"), *sys.path]):
    trial = importlib.import_module("service_element_search")


class ServiceSearchTests(unittest.TestCase):
    def test_escape_and_prefilter_keep_original_predicate(self):
        self.assertEqual(trial.literal("!a%_!"), "%!!a!%!_!!%")
        pred, bindings = trial.where("A%XyZ", True)
        self.assertEqual(bindings, ("%A!%XyZ%", "%A!%XyZ%"))
        self.assertTrue(pred.endswith(trial.PREFILTER + " AND " + trial.EXACT))
        for term in ("i", "ab", "%_!", "éłя", "ab_cd"):
            self.assertEqual(trial.where(term, True), trial.where(term, False))
        self.assertIn("customer=%s", pred)

    def test_reference_binds_to_actual_route_and_refuses_changed_source(self):
        source = ROOT / "alerta" / "views" / "queue.py"
        original = source.read_text()
        trial.assert_original(original)
        with self.assertRaises(ValueError):
            trial.assert_original(original.replace("member.label ILIKE", "member.label LIKE"))
        with TemporaryDirectory() as tmp:
            source_export = Path(tmp) / "stock"
            path = source_export / "alerta" / "views" / "queue.py"
            path.parent.mkdir(parents=True)
            path.write_text(original)
            (source_export / 'alerta/app.wsgi').symlink_to('../deploy/app.wsgi')
            candidate = Path(tmp) / "candidate"
            trial.candidate_export(source_export, candidate)
            modified = (candidate / "alerta" / "views" / "queue.py").read_text()
            ast.parse(modified)
            self.assertTrue((candidate / "alerta/app.wsgi").is_symlink())
            self.assertEqual(path.read_text(), original)
            self.assertEqual(modified.count("parts.append(SERVICE_SUBSTRING_SQL)"), 1)
            self.assertIn("public.trial_service_text(service) ILIKE", modified)

    def test_all_id_truth_extends_beyond_page_and_includes_group_counts(self):
        class Cursor(list):
            def execute(self, sql, bindings):
                self.sql, self.bindings = sql, bindings

        cur = Cursor((str(i), "major", "open") for i in range(15))
        state = trial.full(cur, "%", "east", False)
        self.assertEqual(state["first"], [str(i) for i in range(10)])
        self.assertEqual(state["count"], 15)
        self.assertEqual(state["severity"], {"major": 15})
        self.assertEqual(state["status"], {"open": 15})
        self.assertEqual(
            state["digest"], hashlib.sha256("".join(str(i) + "\n" for i in range(15)).encode()).hexdigest()
        )
        self.assertEqual(cur.bindings, ("east", trial.CUTOFF, "%!%%"))
        self.assertIn("ORDER BY last_receive_time DESC, id DESC", cur.sql)

    def test_collation_probe_binds_same_literal_pattern_to_both_predicates(self):
        class Cursor:
            def execute(self, sql, bindings=None):
                self.bindings = bindings

            def __iter__(self):
                return iter([("C",), ("tr-x-icu",)])

            def fetchone(self):
                assert self.bindings == (self.bindings[0],) * 4
                return (0, int(self.bindings[0] == "%fron\x1ftier%"))

        result = trial.collation_probe(Cursor())
        self.assertEqual(result["C"], {"false_negatives": 0, "concat_only_false_positives": 1})
        self.assertEqual(result["C"], result["tr-x-icu"])

    def test_labeled_boundary_terms_are_distinct(self):
        self.assertEqual(trial.TERMS["boundary"], "fron\x1ftier")
        self.assertNotEqual(trial.TERMS["boundary"], trial.TERMS["glued"])
        self.assertTrue(trial.eligible(trial.TERMS["boundary"]))
        self.assertIn("pg_catalog.text[]", trial.TRGM_DDL)
        self.assertIn("SET search_path=pg_catalog", trial.TRGM_DDL)
