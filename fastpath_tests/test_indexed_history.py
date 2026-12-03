import unittest
from unittest.mock import MagicMock, patch

from flask import Flask
from werkzeug.datastructures import MultiDict

from alerta.database.backends.postgres.base import Backend
from alerta.database.backends.postgres.history_page import configure_indexed_history
from alerta.database.backends.postgres.utils import Alerts


class IndexedHistoryTest(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.config.update(HISTORY_LIMIT=100, FASTPATH_INDEXED_HISTORY=True)
        self.enterContext(self.app.app_context())

    def test_requires_both_ready_indexes_at_worker_start(self):
        for ready in (False, True):
            conn = MagicMock()
            conn.cursor.return_value.__enter__.return_value.fetchone.return_value = (ready,)
            configure_indexed_history(self.app, conn)
            self.assertEqual(bool(self.app.extensions.get('fastpath.indexed_history')), ready)
        self.app.config['HISTORY_LIMIT'] = 50
        invalid_conn = MagicMock()
        configure_indexed_history(self.app, invalid_conn)
        invalid_conn.cursor.assert_not_called()

    def test_project_scope_in_both_parent_lists_and_fallback_for_other_shapes(self):
        backend = Backend()
        self.app.extensions['fastpath.indexed_history'] = True
        cases = [
            ({}, None, 1, 10, True), ({}, ['ACME'], 3, 100, True),
            ({}, ['ACME', 'EAST'], 1, 10, False), ({'resource': 'node-1'}, ['ACME'], 1, 10, False),
            ({'from-date': '2025-01-01T00:00:00.000Z'}, None, 1, 10, False), ({}, None, 2, 1000, False),
        ]
        for args, customers, page, size, expected in cases:
            with self.subTest(case=(args, customers, page, size)):
                query = Alerts.from_params(MultiDict(args), customers=customers)
                with patch.object(backend, '_fetchall', return_value=[]) as fetch:
                    self.assertEqual(backend.get_history(query, page, size), [])
                statement, bindings = fetch.call_args.args
                self.assertEqual('WITH seed AS MATERIALIZED' in statement, expected)
                self.assertEqual(statement.count(query.where), 2 if expected else 1)
                if customers:
                    self.assertEqual(bindings['customers'], customers)
                    if expected:
                        self.assertIn('WHERE a.customer=ANY(%(customers)s)', statement)
                if expected:
                    self.assertEqual(bindings['offset'], (page - 1) * size)
                else:
                    self.assertEqual(fetch.call_args.kwargs, {'limit': size, 'offset': (page - 1) * size})
