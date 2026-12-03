"""Independent rank model and source-only checks; no database or HTTP service."""
import math
import random
import unittest

if __package__:
    from . import adaptive_history_trial as trial
else:
    import adaptive_history_trial as trial


def rank(stamp, parent, pos):
    return (stamp is not None, -stamp if stamp is not None else 0, parent, pos)


def all_hits(parent, history):
    return [rank(stamp, parent, pos) for pos, stamp in enumerate((history or [])[:trial.LIMIT], 1)]


def simulate(parents, size, page, authorized=None):
    histories = [(name, all_hits(name, history)) for name, (tenant, history) in parents.items()
                 if authorized is None or tenant in authorized]
    eligible = sorted([(min(hits), hits) for _, hits in histories if hits], key=lambda row: row[0])
    k, offset = size * page, size * (page - 1)
    first = eligible[:trial.seed_count(k)]
    seed_hits = sorted(hit for _, hits in first for hit in hits)
    cutoff = seed_hits[k - 1][:2] if len(seed_hits) >= k else None
    tail = [row for row in eligible[len(first):k] if cutoff is None or row[0][:2] <= cutoff]
    page_rows = sorted(seed_hits + [hit for _, hits in tail for hit in hits])[offset:k]
    flat = sorted(hit for _, hits in eligible for hit in hits)[offset:k]
    return flat, page_rows, len(first) + len(tail)


class AdaptiveBoundTests(unittest.TestCase):
    def test_null_beats_actual_positive_infinity_absent_parents_do_not_consume_cap(self):
        data = {'a-inf': ('x', [math.inf]), 'z-null': ('x', [None]), 'c-null-array': ('x', None),
                'd-empty': ('x', []), 'b-other': ('y', [None])}
        expected, got, count = simulate(data, 1, 1, {'x'})
        self.assertEqual(expected, got)
        self.assertEqual(got[0][2], 'z-null')
        self.assertEqual(count, 1)

    def test_more_than_a_page_of_nulls_and_repeated_times_across_offset_boundaries(self):
        data = {f'parent-{i:03}': ('shared', [None] * 75 + [math.inf] * 24 + [-math.inf, None])
                for i in range(49)}
        for size, page in ((1000, 1), (1000, 2), (1000, 4), (300, 16), (100, 72)):
            expected, got, _ = simulate(data, size, page)
            self.assertEqual(expected, got)

    def test_randomized_depths_ties_tenants_and_empty_pages(self):
        rng = random.Random(162)
        stamps = (None, math.inf, -math.inf, -50, -1, 0, 0, 0, 1, 15, 100)
        for _ in range(120):
            data = {f'parent-{i:03}': (rng.randrange(4), rng.choices(stamps, k=rng.choice((0, 1, 3, 10, 103))))
                    for i in range(rng.randrange(1, 60))}
            for tenants in (None, {0, 2}, {3}):
                size, page = rng.randrange(1, 91), rng.randrange(1, 11)
                expected, got, count = simulate(data, size, page, tenants)
                self.assertEqual(expected, got)
                self.assertLessEqual(count, size * page)

    def test_seed_underflows_and_selectivity_can_prune_without_sacrificing_rows(self):
        sparse = {f'p{i:03}': ('t', [i]) for i in range(200)}
        flat, got, count = simulate(sparse, 100, 1)
        self.assertEqual(flat, got)
        self.assertEqual(count, 100)
        packed = {f'p{i:03}': ('t', [i] * 100) for i in range(200)}
        flat, got, count = simulate(packed, 100, 1)
        self.assertEqual(flat, got)
        self.assertLess(count, 100)

    def test_predicate_applies_to_each_parent_scan_and_materialized_seed_is_reused(self):
        sql = trial.candidate("customer = 'selected'", 100, 3, True)
        self.assertEqual(sql.count("customer = 'selected'"), 2)
        self.assertIn('seed_hits AS MATERIALIZED', sql)
        self.assertIn('OFFSET 299 LIMIT 1', sql)
        self.assertIn('LIMIT 262 OFFSET 38', sql)
        self.assertIn('LIMIT 100 OFFSET 200', sql)
        self.assertIn('WITH ORDINALITY', sql)


if __name__ == '__main__':
    unittest.main()
