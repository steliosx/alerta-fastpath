import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from flask import Flask

from alerta.database.backends.postgres.base import Backend, Record


class HistoryProjectionTest(unittest.TestCase):
    def test_page_keeps_event_fields_without_fetching_its_parent_array(self):
        app = Flask(__name__)
        app.config['HISTORY_LIMIT'] = 100
        backend = Backend()
        query = SimpleNamespace(where='customer=%(tenant)s', vars={'tenant': 'west'})
        recent = Record('event-id', 'host', 'Disk', 'Prod', 'major', 'open', ['db'],
                        'Storage', '91', 'capacity', ['desk'], {'site': 'A'}, 'monitor',
                        datetime(2026, 1, 1, tzinfo=timezone.utc), 'operator', 900, 'status', 'west')
        legacy = recent._asdict()
        legacy.pop('user')
        legacy.pop('timeout')
        with app.app_context(), patch.object(backend, '_fetchall',
                                              return_value=[recent, SimpleNamespace(**legacy)]) as fetch:
            records = backend.get_history(query, page=2, page_size=5)

        self.assertEqual(records, [recent, recent._replace(user=None, timeout=None)])
        statement, params = fetch.call_args.args
        projection, source = ' '.join(statement.split()).split(' FROM ', 1)
        self.assertNotIn('history', projection)
        self.assertIn('unnest(history[1:100])', source)
        self.assertIn('WHERE customer=%(tenant)s ORDER BY update_time DESC', source)
        self.assertEqual(params, {'tenant': 'west'})
        self.assertEqual(fetch.call_args.kwargs, {'limit': 5, 'offset': 5})
