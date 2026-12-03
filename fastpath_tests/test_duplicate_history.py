"""Check which PostgreSQL assignment is used for normal duplicates and true history updates."""
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from flask import Flask
from alerta.database.backends.postgres import Backend


class DuplicateHistoryTest(unittest.TestCase):
    def capture(self, history, customer=None, limit=100):
        app = Flask('dedup-history')
        app.config['HISTORY_LIMIT'] = limit
        alert = SimpleNamespace(customer=customer, update_time=None)
        backend = Backend()
        backend._updateone = Mock(return_value='updated')
        with app.app_context():
            self.assertEqual(backend.dedup_alert(alert, history), 'updated')
        (query, bindings), options = backend._updateone.call_args
        self.assertIs(bindings['history'], history)
        self.assertTrue(options['returning'])
        return query

    def test_ordinary_duplicate_keeps_trigger_target_and_checks_stored_bounds(self):
        query = self.capture(None, limit=23)
        self.assertIn('history=CASE WHEN array_ndims(history)=1', query)
        self.assertIn('array_lower(history,1)=1', query)
        self.assertIn('array_upper(history,1)<=23', query)
        self.assertIn('THEN history ELSE (%(history)s || history)[1:23] END', query)
        self.assertIn('customer IS NULL', query)
        self.assertIn('RETURNING *', query)

    def test_actual_changes_and_explicit_empty_array_use_the_existing_qualified_update(self):
        for history in ([], object()):
            query = self.capture(history, customer='test', limit=1)
            self.assertIn('history=(%(history)s || history)[1:1]', query)
            self.assertNotIn('array_ndims', query)
            self.assertIn('customer=%(customer)s', query)

    def test_nonstandard_and_out_of_range_limits_preserve_the_original_subscript(self):
        for limit in ('', '50', 0, -2, 2**31):
            query = self.capture(None, limit=limit)
            self.assertNotIn('array_ndims', query)
            self.assertIn(f'history=(%(history)s || history)[1:{limit}]', query)
