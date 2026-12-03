import logging
import unittest
from collections import namedtuple
from types import SimpleNamespace
from unittest.mock import patch

from flask import Flask, Request
from werkzeug.datastructures import MultiDict

from alerta.auth.utils import create_token
from alerta.database.backends.postgres import Alerts, Backend
from alerta.database.backends.postgres.base import Record
from alerta.exceptions import ExceptionHandlers
from alerta.models.alert import Alert
from alerta.models.metrics import Timer
from alerta.utils.logging import ContextFilter, Logger
from alerta.utils.tracing import Tracing
from alerta.views import api
from alerta.webhooks import webhooks


class RequestFlowTest(unittest.TestCase):
    def test_alert_uuid_uses_one_scoped_primary_key_lookup(self):
        backend = Backend()
        ident = '80e09eee-73dc-430c-b2c9-107bc1f3bce3'
        row = object()
        customers = ['west']
        with patch.object(backend, '_fetchone', return_value=row) as fetch:
            self.assertIs(backend.get_alert(ident, customers), row)
            sql, params = fetch.call_args.args
            self.assertEqual(fetch.call_count, 1)
            self.assertIn('WHERE id=%(id)s AND customer=ANY(%(customers)s)', sql)
            self.assertEqual(params, {'id': ident, 'customers': customers})
            self.assertNotIn('~*', sql)

        for value in (ident, ident[:8], ident.upper(), 'site-custom-001'):
            with self.subTest(value=value), patch.object(backend, '_fetchone') as fetch:
                fetch.side_effect = [None, row] if value == ident else [row]
                self.assertIs(backend.get_alert(value, customers), row)
                sql, params = fetch.call_args.args
                self.assertIn('last_receive_id ~*', sql)
                self.assertIn('customer=ANY(%(customers)s)', sql)
                self.assertEqual(params, {'id': '^' + value, 'customers': customers})

    def test_transition_history_keeps_order_and_only_decodes_needed_rows(self):
        app = Flask(__name__)
        app.config['HISTORY_LIMIT'] = 100
        alert = Alert('node', 'disk', timeout=60, status='open', severity='major', customer='west')
        backend = Backend()
        row = Record(**dict.fromkeys(Record._fields))._replace(attributes={}, service=[], tags=[])
        # Tied event times can occur. Preserve the same ordered SQL query
        # for both paths and compare the part the state machine consumes.
        rows = [row._replace(status=status, type=kind, timeout=i, value=str(i)) for i, (kind, status) in enumerate([
            ('value', 'ack'), ('note', 'shelved'), ('ack', 'ack'), ('shelve', 'shelved'), ('new', 'open'),
        ])]
        with app.app_context(), patch('alerta.models.alert.db', backend), patch.object(backend, 'get_db') as conn:
            cursor = conn.return_value.cursor.return_value.__enter__.return_value
            for size in (0, 1, len(rows)):
                with self.subTest(size=size):
                    cursor.fetchall.return_value = rows[:size]
                    cursor.fetchmany.return_value = rows[:min(size, 2)]
                    reference = alert.get_alert_history(alert)
                    original_query = cursor.execute.call_args
                    cursor.fetchall.return_value = rows[:min(size, 3)]
                    cursor.fetchmany.reset_mock()
                    recent = alert._get_hist_info()
                    if size > 1:
                        self.assertEqual(cursor.execute.call_args, original_query)
                        cursor.fetchmany.assert_called_once_with(2)
                    else:
                        self.assertTrue(cursor.execute.call_args.args[0].endswith(' LIMIT 3 OFFSET 0'))
                        cursor.fetchmany.assert_not_called()
                    self.assertEqual(recent, (reference[0].status if reference else None,
                                              reference[0].value if reference else None,
                                              reference[1].status if size > 1 else None,
                                              reference[1].timeout if size > 1 else None))
            cursor.fetchall.return_value = rows
            cursor.fetchmany.reset_mock()
            for action, expected in [('unack', ('shelved', 3)), ('unshelve', ('open', 4))]:
                self.assertEqual(alert._get_hist_info(action)[2:], expected)
            cursor.fetchall.return_value = rows[:2]
            self.assertEqual(alert._get_hist_info('unack')[2:], ('open', None))
            cursor.fetchmany.assert_not_called()

    def test_transition_distinct_times_and_tie_at_second_entry(self):
        backend = Backend()
        with Flask(__name__).app_context(), patch.object(backend, 'get_db') as conn:
            cursor = conn.return_value.cursor.return_value.__enter__.return_value
            for times, tied in [([9, 7, 4], False), ([9, 7, 7], True), ([None, None, 1], True)]:
                rows = [SimpleNamespace(update_time=t) for t in times]
                cursor.fetchall.return_value = rows
                cursor.fetchmany.return_value = ['original', 'ordering']
                cursor.reset_mock()
                result = backend._transition_history_rows('SELECT rows', {})
                self.assertEqual(result, ['original', 'ordering'] if tied else rows[:2])
                self.assertEqual(cursor.execute.call_count, 2 if tied else 1)
            with patch.object(backend, '_select_rows', return_value=[]) as site:
                self.assertEqual(backend._transition_history_rows('SELECT rows', {}), [])
                site.assert_called_once_with('SELECT rows LIMIT 100 OFFSET 0', {}, fetch_size=2)

    def test_site_alert_history_hook_keeps_its_original_call_signature(self):
        marker = SimpleNamespace(status='ack', value='1', timeout=60, change_type='note')

        class SiteAlert(Alert):
            @staticmethod
            def get_alert_history(alert):
                return [marker]

        alert = SiteAlert('node', 'disk', timeout=60, status='open', severity='major')
        with patch('alerta.models.alert.db') as db:
            self.assertEqual(alert._get_hist_info(), ('ack', '1', None, None))
            db.get_recent_alert_history.assert_not_called()

        class SiteBackend(Backend):
            def get_alert_history(self, alert, page, page_size):
                return list(range(page_size)) if page == 1 else []

        self.assertEqual(SiteBackend().get_recent_alert_history(alert), [0, 1])

    def test_both_distributions_share_one_filtered_statement(self):
        query = Alerts.from_params(MultiDict([('severity', 'major')]), customers=['west'])
        row = namedtuple('Row', 'severity status by_severity count')
        db = Backend()
        rows = [row('major', None, 1, 3), row(None, 'ack', 0, 2), row(None, None, 0, 1)]
        with patch.object(db, '_fetchall', return_value=rows) as fetch:
            self.assertEqual(db.get_severity_status_counts(query), ({'major': 3}, {'ack': 2, None: 1}))
        fetch.assert_called_once()
        sql, bindings = fetch.call_args.args
        self.assertIn(query.where, sql)
        self.assertIn('GROUP BY GROUPING SETS ((severity), (status))', sql)
        self.assertIs(bindings, query.vars)
        self.assertEqual(bindings, {'customers': ['west'], 'severity': 'major'})
        with patch.object(db, '_fetchall', return_value=[]):
            self.assertEqual(db.get_severity_status_counts(query), ({}, {}))

    def test_custom_backend_distributions_keep_their_implementations(self):
        query = Alerts.from_params(MultiDict(), customers=['west'])

        class SiteBackend(Backend):
            def get_counts_by_status(self, query):
                return {query.vars['customers'][0]: 6}

        db = SiteBackend()
        with patch.object(db, '_fetchall', return_value=[]) as fetch:
            self.assertEqual(db.get_severity_status_counts(query), ({}, {'west': 6}))
        self.assertIn('GROUP BY severity', fetch.call_args.args[0])

    def test_bulk_routes_propagate_the_authenticated_customer_set(self):
        app = Flask(__name__)
        app.config.from_object('alerta.settings')
        app.config.update(SECRET_KEY='request-flow-local-unit-test-only-key', AUTH_REQUIRED=True,
                          ALLOW_READONLY=False, CUSTOMER_VIEWS=True)
        app.register_blueprint(api)
        Tracing(app)
        ExceptionHandlers().register(app)
        client = app.test_client()
        routes = [
            ('PUT', '/_bulk/alerts/status', {'status': 'open'}, 'find_all', 404),
            ('PUT', '/_bulk/alerts/action', {'action': 'ack'}, 'find_all', 404),
            ('PUT', '/_bulk/alerts/tag', {'tags': ['team']}, 'tag_find_all', 200),
            ('PUT', '/_bulk/alerts/untag', {'tags': ['team']}, 'untag_find_all', 200),
            ('PUT', '/_bulk/alerts/attributes', {'attributes': {'team': 'test'}}, 'update_attributes_find_all', 200),
            ('DELETE', '/_bulk/alerts', None, 'delete_find_all', 200),
        ]
        for customers in (['west', 'north'], []):
            with app.test_request_context('/'):
                token = create_token('op', 'Operator', 'op', 'basic', customers, ['write:alerts']).tokenize()
            for method, route, body, model_method, expected in routes:
                with self.subTest(route=route, customers=customers), patch.object(
                    Alert, model_method, return_value=[]
                ) as execute, patch('alerta.views.bulk.qb', SimpleNamespace(alerts=Alerts)), patch.object(Timer, 'stop_timer'):
                    response = client.open(route, method=method, json=body, headers={'Authorization': f'Bearer {token}'})
                    self.assertEqual(response.status_code, expected)
                    query = execute.call_args.args[0]
                    self.assertEqual(query.vars.get('customers', []), customers)
                    self.assertEqual('customer=ANY(%(customers)s)' in query.where, bool(customers))
                    self.assertEqual(client.open(route, method=method, json=body).status_code, 401)
                    execute.assert_called_once()

    def test_webhook_access_logging_uses_only_the_route_template(self):
        app = Flask(__name__)
        app.register_blueprint(webhooks)
        with app.test_request_context('/webhooks/site/private-path?tag=query', method='POST', data=b'body'):
            record = logging.makeLogRecord({})
            with patch.object(Request, 'get_data', side_effect=AssertionError('unexpected body read')):
                app.preprocess_request()
                ContextFilter().filter(record)
                with self.assertLogs(app.logger, 'INFO') as logs:
                    Logger.log_response(app.response_class('done'))
            self.assertEqual((record.url, record.reqargs, record.data), ('/webhooks/<webhook>/<path:path>', {}, None))
            self.assertIn(record.url, logs.output[0])
            for private in ('private-path', 'tag=query', 'body'):
                self.assertNotIn(private, logs.output[0])
