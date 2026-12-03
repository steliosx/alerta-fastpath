from dataclasses import replace
from datetime import timedelta, timezone
from pathlib import Path
import unittest

from blackout_retention import (
    arm_order,
    CASES,
    COMPOUND_FILTER,
    PAIR_FILTER,
    SQL_EDGE_CASES,
    WILDCARD_CASES,
    emitted,
    lookup_callable,
    optimized_export,
    payload,
    RELATIVE_BACKEND,
    SPAN,
)


class BlackoutTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        text = (Path(__file__).resolve().parents[1] / RELATIVE_BACKEND).read_text()
        cls.stock = lookup_callable(text)
        cls.ranged = lookup_callable(optimized_export(text))
        cls.compound = lookup_callable(optimized_export(text, "coalesced"))
        cls.pairs = lookup_callable(optimized_export(text, "array_lookup"))

    def test_additive_scope_and_time_predicate(self):
        for views in (False, True):
            for case in WILDCARD_CASES:
                before, a = emitted(self.stock, case, views)
                after, b = emitted(self.ranged, case, views)
                self.assertEqual(before, after.replace(" AND " + SPAN + " @> %(create_time)s::timestamp", ""))
                self.assertEqual(a, b)
                self.assertIn("start_time <= %(create_time)s AND end_time > %(create_time)s", before)
                self.assertEqual("customer IS NULL OR customer=" in after, views)

    def test_compound_lookup_keeps_authoritative_wildcards(self):
        for views in (False, True):
            for c in WILDCARD_CASES + SQL_EDGE_CASES:
                before, params = emitted(self.stock, c, views)
                after, candidate = emitted(self.compound, c, views)
                self.assertEqual(after.replace(" AND " + COMPOUND_FILTER, ""), before)
                self.assertEqual(params, candidate)
        custom = replace(CASES[0], event=object())
        self.assertEqual(emitted(self.stock, custom, True), emitted(self.compound, custom, True))

    def test_joint_pair_predicate_keeps_all_wildcard_combinations(self):
        self.assertEqual(PAIR_FILTER.count("ARRAY[event,resource] = ARRAY["), 4)
        for c in WILDCARD_CASES + SQL_EDGE_CASES:
            before, _ = emitted(self.stock, c, True)
            query, _ = emitted(self.pairs, c, True)
            self.assertEqual(before, query.replace(" AND " + PAIR_FILTER, ""))

    def test_plugin_aware_datetime_keeps_original(self):
        c = CASES[0]
        different = replace(c, at=c.at.replace(tzinfo=timezone(timedelta(hours=-5))))
        for views in (True, False):
            self.assertEqual(emitted(self.stock, different, views), emitted(self.ranged, different, views))

    def test_case_identities_and_millisecond_boundaries(self):
        self.assertEqual(len({payload(c, i)["id"] for c in CASES for i in range(25)}), len(CASES) * 25)
        before = next(c for c in CASES if c.name == "before_window")
        self.assertEqual(payload(before, 0)["createTime"], "2026-01-15T11:59:59.999Z")
        self.assertEqual(arm_order(0), arm_order(1)[::-1])
        self.assertEqual(len(set(arm_order(0))), 4)
