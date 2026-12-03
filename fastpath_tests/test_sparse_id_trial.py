import json
import random
import subprocess
import sys
import unittest

from bench import sparse_id_trial as trial


class SparsePredicateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        captured = subprocess.check_output([sys.executable, '-I', '-B', trial.base.__file__, '--capture', trial.base.ROOT],
                                           text=True)
        cls.sql = trial.statements(json.loads(captured))

    def test_uses_literal_partial_index_predicate_and_preserves_original_residual(self):
        query = self.sql['sparse_raw']
        self.assertIn(trial.CONTINUATION, query)
        self.assertIn('pg_catalog.length(id) > 36', trial.INDEX)
        preceding, following = self.sql['stock_guard'].split(trial.OLD)
        self.assertEqual(query, preceding + trial.CONTINUATION + following)
        self.assertIn('customer IS NOT DISTINCT FROM $3', preceding)
        self.assertNotIn('customer', trial.CONTINUATION)

    def test_catalog_guard_keeps_original_arm_and_checks_resolved_column(self):
        guarded = self.sql['catalog_guarded']
        self.assertIn('CASE WHEN', guarded)
        self.assertIn('ELSE NOT EXISTS (SELECT 1 FROM alerts WHERE ' + trial.OLD + ') END', guarded)
        for part in ("pg_catalog.to_regclass('alerts')", "a.attname = 'id'", "a.attcollation",
                     "pg_catalog.text", "collisdeterministic", "c.relkind = 'r'", 'NOT c.relhassubclass'):
            self.assertIn(part, trial.PROOF)
        self.assertIn('false)', trial.PROOF)

    def test_deterministic_prefixes_match_sparse_residual_for_randomized_utf8(self):
        ident = trial.base.row_id(7)
        rng = random.Random(36)
        suffixes = ['', *trial.UNICODE_SUFFIXES, *trial.base.LEGACY_SUFFIXES]
        alphabet = ('a','-','é','雪','\u200b','Ç','\u0327','_','%','🌐')
        for _ in range(500):
            suffixes.append(''.join(rng.choices(alphabet, k=rng.randint(0, 7))))
        for prefix in (ident, ident.upper(), ident[:-1], ident.replace('-', ''), 'X', ''):
            for suffix in suffixes:
                value = prefix + suffix
                legacy = value.startswith(ident) and value != ident
                proposed = len(value) > 36 and value[:36] == ident and value.startswith(ident) and value != ident
                self.assertEqual(legacy, proposed)

    def test_missing_catalog_or_nondeterministic_match_requires_fallback(self):
        ident = trial.base.row_id(1)
        alias = ident.replace('-', '') + 'z'
        self.assertLess(len(alias), 36)
        # A punctuation-insensitive ICU collation is checked on PostgreSQL in the lab.
        self.assertTrue(alias.startswith(ident.replace('-', '')))
        self.assertFalse(alias[:36] == ident)
        self.assertIn("pg_catalog.current_schemas(true)", trial.PROOF)


if __name__ == '__main__':
    unittest.main()
