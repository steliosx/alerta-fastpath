"""Contract tests for the PostgreSQL operator queue."""

from collections import namedtuple
from datetime import datetime
from unittest import TestCase
from unittest.mock import Mock, patch

from flask import Flask, g
from werkzeug.datastructures import MultiDict

from alerta.database.backends.postgres import Alerts, Backend
from alerta.exceptions import ApiError
from alerta.views import queue

Row = namedtuple('Row', 'id lastReceiveTime updateTime')


class QueueTest(TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.secret_key = 'test-secret'
        context = self.app.test_request_context()
        context.push()
        self.addCleanup(context.pop)
        g.login, g.customers = 'desk', ['west']
        mock_db = patch.object(queue, 'db')
        self.db = mock_db.start()
        self.addCleanup(mock_db.stop)
        qb = patch.object(queue, 'qb', alerts=Alerts)
        qb.start()
        self.addCleanup(qb.stop)

    def test_first_page_reads_only_compact_rows_and_keeps_full_precision(self):
        date = datetime(2026, 1, 1, 2, 3, 4, 123001)
        rows = [Row('b', date, None), Row('a', date, None)]
        self.db.get_operator_queue.return_value = rows
        params = MultiDict([('page-size', '1'), ('resource', '~literal_name'), ('service', 'test')])
        page = queue.queue_page(params)
        self.assertEqual([r['id'] for r in page['alerts']], ['b'])
        self.assertEqual(page['alerts'][0]['lastReceiveTime'], '2026-01-01T02:03:04.123001Z')
        self.assertIsNone(page['alerts'][0]['updateTime'])
        self.assertNotIn('total', page)
        self.assertTrue(page['more'])
        self.db.get_severity_status_counts.assert_not_called()
        call = self.db.get_operator_queue.call_args
        self.assertEqual(call.kwargs, {'limit': 2, 'after': None})
        self.assertEqual(call.args[0].vars['customers'], ['west'])
        self.assertEqual(call.args[0].vars['_queue_resource'], '~literal_name')
        params['cursor'] = page['nextCursor']
        self.db.get_operator_queue.return_value = rows[1:]
        rest = queue.queue_page(params)
        self.assertEqual(rest['asOf'], page['asOf'])
        self.assertIsNone(rest['nextCursor'])
        self.assertFalse(rest['more'])
        self.assertEqual(self.db.get_operator_queue.call_args.kwargs['after'],
                         ('2026-01-01T02:03:04.123001Z', 'b'))

    def test_cursor_and_filter_validation(self):
        date = datetime(2026, 1, 1)
        self.db.get_operator_queue.return_value = [Row('a', date, None), Row('b', date, None)]
        params = MultiDict([('page-size', '1'), ('environment', 'prod')])
        token = queue.queue_page(params)['nextCursor']
        for changed in [{'cursor': token, 'environment': 'dev'}, {'cursor': token + 'x'},
                        {'cursor': token, 'environment': 'prod', 'as-of': '2000-01-01T00:00:00.000Z'},
                        {'page-size': '0'}, {'page-size': '101'}, {'page-size': 'x'},
                        {'as-of': 'bad'}, {'page': '2'}, {'service': ''}]:
            with self.subTest(changed=changed), self.assertRaises(ApiError):
                queue.queue_page(MultiDict(changed))
        params['cursor'] = token
        g.customers = ['east']
        with self.assertRaises(ApiError):
            queue.queue_page(params)
        with self.assertRaises(ApiError):
            queue.queue_page(MultiDict([('q', 'a'), ('q', 'b')]))

    def test_scalar_customer_hint_uses_only_the_existing_visibility_scope(self):
        cutoff = '2026-01-01T00:00:00.000000Z'
        for scope in (['west'], [''], [], None, ['west', 'east'], [None]):
            with self.subTest(scope=scope):
                g.customers = scope
                query = queue._filtered_query(MultiDict(), {}, cutoff, ordered_page=True)
                self.assertEqual('customer=ANY(%(customers)s)' in query.where, bool(scope))
                if scope in (['west'], ['']):
                    self.assertEqual(query.vars['_queue_single_customer'], query.vars['customers'][0])
                else:
                    self.assertNotIn('_queue_single_customer', query.where)

        g.customers = ['west']
        for search, pickers, ordered in ((MultiDict(), {}, False),
                                         (MultiDict(), {'status': ['open']}, True),
                                         (MultiDict({'q': 'event:foo'}), {}, True)):
            query = queue._filtered_query(search, pickers, cutoff, ordered_page=ordered)
            self.assertNotIn('_queue_single_customer', query.vars)
            self.assertEqual(query.vars['customers'], ['west'])

    def test_unfiltered_page_passes_its_scalar_hint_to_the_actual_queue_read(self):
        self.db.get_operator_queue.return_value = []
        queue.queue_page(MultiDict({'page-size': '10'}))
        self.assertEqual(self.db.get_operator_queue.call_args.args[0].vars['_queue_single_customer'], 'west')
        queue.queue_page(MultiDict({'service-contains': 'not-found', 'page-size': '10'}))
        self.assertNotIn('_queue_single_customer', self.db.get_operator_queue.call_args.args[0].vars)

    def test_filtered_hint_requires_one_admitted_field_and_one_unmodified_customer(self):
        self.app.extensions['fastpath.filtered_queue_fields'] = frozenset({'status'})
        g.customers = ['west']
        query = queue._filtered_query(MultiDict(), {'status': ['open']}, '2026-01-01', ordered_page=True)
        self.assertEqual(query.vars['customers'], ['west'])
        self.assertEqual(query.vars['_queue_single_customer'], 'west')
        self.assertIn('customer=ANY(%(customers)s)', query.where)
        self.assertEqual(query.vars['_queue_status'], 'open')
        for customers, pickers, search, ordered in (
            (['west'], {'severity': ['critical']}, {}, True),
            (['west'], {'status': ['open', 'ack']}, {}, True),
            (['west'], {'status': ['open'], 'severity': ['major']}, {}, True),
            (['west', 'east'], {'status': ['open']}, {}, True),
            ([], {'status': ['open']}, {}, True),
            (['west'], {'status': ['open']}, {}, False),
            (['west'], {'status': ['open']}, {'q': 'event:foo'}, True),
        ):
            with self.subTest(customers=customers, pickers=pickers, search=search, ordered=ordered):
                g.customers = customers
                query = queue._filtered_query(MultiDict(search), pickers, '2026-01-01', ordered_page=ordered)
                self.assertNotIn('_queue_single_customer', query.vars)

    def test_custom_customer_query_builder_keeps_its_visibility_semantics(self):
        class Custom(Alerts):
            @staticmethod
            def from_params(*args, **kwargs):
                return Alerts.from_params(*args, **kwargs)._replace(where='custom_filter()')
        self.app.extensions['fastpath.filtered_queue_fields'] = frozenset({'status'})
        with patch.object(queue.qb, 'alerts', Custom):
            for pickers in ({}, {'status': ['open']}):
                query = queue._filtered_query(MultiDict(), pickers, '2026-01-01T00:00:00.000000Z', ordered_page=True)
                self.assertIn('custom_filter()', query.where)
                self.assertNotIn('_queue_single_customer', query.vars)

    def test_multi_customer_page_keeps_scope_seek_and_lookahead(self):
        self.app.extensions['fastpath.multi_customer_queue'] = True
        g.customers = ['west', 'west', 'east']
        db = Backend()
        db._fetchall = Mock(return_value=[])
        query = queue._filtered_query(MultiDict(), {}, '2026-01-01', ordered_page=True)
        db.get_operator_queue(query, 11, ('2025-12-31', 'last'))
        statement, binds = db._fetchall.call_args.args
        self.assertIn('CROSS JOIN LATERAL', statement)
        self.assertIn('customer=ANY(%(customers)s)', statement)
        self.assertIn('alerts.customer=scope.name', statement)
        self.assertIn('(last_receive_time, id) <', statement)
        self.assertEqual(statement.count('LIMIT %(_queue_limit)s'), 2)
        self.assertEqual(binds['customers'], g.customers)
        self.assertEqual(binds['_queue_limit'], 11)

    def test_site_adjusting_the_builtin_visibility_builder_retains_its_shared_rows(self):
        self.app.extensions['fastpath.multi_customer_queue'] = True
        original = Alerts.from_params

        def include_public(*args, **kwargs):
            query = original(*args, **kwargs)
            return query._replace(where=f'({query.where}) OR customer IS NULL')

        with patch.object(Alerts, 'from_params', staticmethod(include_public)):
            for scope in (['west'], ['west', 'east']):
                g.customers = scope
                query = queue._filtered_query(MultiDict(), {}, '2026-01-01', ordered_page=True)
                self.assertIn('OR customer IS NULL', query.where)
                self.assertNotIn('_queue_customers', query.vars)
                self.assertNotIn('_queue_single_customer', query.vars)

    def test_multi_customer_selection_limits(self):
        self.app.extensions['fastpath.multi_customer_queue'] = True
        db = Backend()
        db._fetchall = Mock(return_value=[])
        for scope, pickers in (([], {}), ([None, 'east'], {}), (['east', 'west'], {'status': ['open']}), (['x']*17, {})):
            with self.subTest(scope=scope, pickers=pickers):
                g.customers = scope
                query = queue._filtered_query(MultiDict(), pickers, '2026-01-01', ordered_page=True)
                db.get_operator_queue(query, 11)
                self.assertNotIn('CROSS JOIN LATERAL', db._fetchall.call_args.args[0])
        g.customers = ['east', 'west']
        query = queue._filtered_query(MultiDict(), {}, '2026-01-01', ordered_page=True)
        for flag in (True, False):
            self.app.extensions['fastpath.multi_customer_queue'] = flag
            custom = query._replace(where='customer IS NULL OR customer=ANY(%(_queue_customers)s)',
                                    vars=dict(query.vars, _queue_customers=['public']))
            db.get_operator_queue(custom, 11)
            statement, values = db._fetchall.call_args.args
            self.assertNotIn('CROSS JOIN LATERAL', statement)
            self.assertIn(custom.where, statement)
            self.assertEqual(values['_queue_customers'], ['public'])
        db.get_operator_queue(query, 11)
        self.assertNotIn('CROSS JOIN LATERAL', db._fetchall.call_args.args[0])

    def test_sql_is_one_limited_projection(self):
        db = Backend()
        db._fetchall = Mock(return_value=[])
        query = queue._filtered_query(MultiDict(), {'id-prefix': ['Pr%!_'], 'receipt-id': ['-x']},
                                      '2026-01-01T00:00:00.123001Z')
        db.get_operator_queue(query, 11, ('2026-01-01T00:00:00.123001Z', 'id'))
        statement, values = db._fetchall.call_args.args
        self.assertIn('last_receive_id = %(_queue_receipt)s', statement)
        self.assertEqual(values['_queue_prefix'], 'Pr!%!!!_%')
        for wide in ('raw_data', 'history', 'attributes', 'COUNT(', 'OFFSET'):
            self.assertNotIn(wide, statement)
        self.assertIn('ORDER BY last_receive_time DESC, id DESC', statement)
        self.assertIn('customer=ANY(%(customers)s)', statement)
        self.assertEqual(values['_queue_limit'], 11)
