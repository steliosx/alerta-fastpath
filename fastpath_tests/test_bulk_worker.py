import os
import unittest
from importlib.util import find_spec, module_from_spec
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

import psycopg2
from flask import Flask, current_app, g

from alerta.app import create_celery_app
from alerta.database.backends.postgres import Backend
from alerta.database.base import Database
from alerta.exceptions import DatabaseUnavailable, ForwardingLoop, RejectException, SoftTimeLimitExceeded
from alerta.models.alert import Alert
from alerta.plugins.forwarder import Forwarder
from alerta.utils.api import process_action, process_status
from alerta.utils.hooks import HookTrigger
from alerta.utils.plugin import Plugins


class BulkWorkerTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(Flask(__name__).app_context())
        # Load a private copy of the task body without creating a Celery or database connection.
        spec = find_spec('alerta.tasks')
        self.worker = module_from_spec(spec)
        decorator = SimpleNamespace(task=lambda function: function)
        with patch('alerta.app.create_celery_app', return_value=decorator):
            spec.loader.exec_module(self.worker)
        self.worker.db = Database()

    def test_each_present_alert_receives_the_submitted_action_text_and_timeout(self):
        customers = ['west']
        first = Mock(id='first', status='open')
        changed = first.from_action.return_value
        changed.status = 'shelved'
        last = Mock(id='last', status='ack')
        last.from_action.return_value = last

        with (
            patch.object(Alert, 'find_by_id', side_effect=[first, None, last]) as lookup,
            patch.object(self.worker, 'process_action', side_effect=[
                (first, 'shelve', 'first alert override', 20),
                (last, 'ack', 'operator text', 60),
            ]) as action_hook,
            patch.object(self.worker, 'process_status', return_value=(
                changed, 'shelved', 'first status override',
            )) as status_hook,
        ):
            result = self.worker.action_alerts(
                ['first', 'missing', 'last'], 'ack', 'operator text', 60, 'operator', customers,
            )

        self.assertIsNone(result)
        self.assertEqual(lookup.call_args_list, [call(i, customers) for i in ('first', 'missing', 'last')])
        self.assertEqual(action_hook.call_args_list, [
            call(first, 'ack', 'operator text', 60), call(last, 'ack', 'operator text', 60),
        ])
        first.from_action.assert_called_once_with('shelve', 'first alert override', 20)
        status_hook.assert_called_once_with(changed, 'shelved', 'first alert override')
        changed.from_status.assert_called_once_with('shelved', 'first status override', 20)
        last.from_action.assert_called_once_with('ack', 'operator text', 60)

    def test_failed_items_are_counted_and_later_items_still_run(self):
        rejected = Mock(id='rejected', status='open')
        partial = Mock(id='partial', status='open')
        partial.from_action.return_value.status = 'ack'
        vanished = Mock(id='vanished', status='open')
        changed = vanished.from_action.return_value
        changed.status = 'ack'
        changed.from_status.return_value = None
        missing_at_action = Mock(status='open')
        missing_at_action.from_action.return_value = None
        last = Mock(id='last', status='ack')
        last.from_action.return_value = last
        with (
            patch.object(Alert, 'find_by_id', side_effect=[rejected, partial, vanished, missing_at_action, last]),
            patch.object(self.worker, 'process_action', side_effect=[
                RejectException('private action plugin detail'),
                (partial, 'ack', 'operator text', None),
                (vanished, 'ack', 'operator text', None),
                (missing_at_action, 'ack', 'operator text', None),
                (last, 'ack', 'operator text', None),
            ]),
            patch.object(self.worker, 'process_status', side_effect=[
                RuntimeError('private status plugin detail'),
                (changed, 'ack', 'operator text'),
            ]),
            self.assertRaises(RuntimeError) as raised,
        ):
            self.worker.action_alerts(
                ['rejected', 'partial', 'vanished', 'missing-at-action', 'last'],
                'ack', 'operator text', None, 'operator', ['west'],
            )

        self.assertIn('4 of 5', str(raised.exception))
        self.assertNotIn('private', str(raised.exception))
        rejected.from_action.assert_not_called()
        partial.from_action.assert_called_once_with('ack', 'operator text', None)
        changed.from_status.assert_called_once_with('ack', 'operator text', None)
        last.from_action.assert_called_once_with('ack', 'operator text', None)

    def test_lookup_error_rolls_back_the_lease_before_the_next_lookup(self):
        self.worker.db = Backend()
        conn = g.db = Mock(closed=0)
        g.db_pid = os.getpid()
        last = Mock(status='ack')
        last.from_action.return_value = last

        def lookup(alert_id, customers):
            self.assertEqual(customers, ['west'])
            if alert_id == 'first':
                raise psycopg2.errors.LockNotAvailable('private SQL detail')
            conn.rollback.assert_called_once_with()
            return last

        with patch.object(Alert, 'find_by_id', side_effect=lookup), patch.object(
            self.worker, 'process_action', return_value=(last, 'ack', 'note', 60),
        ), self.assertRaisesRegex(RuntimeError, r'^Bulk action failed on 1 of 2 selected alerts\.$'):
            self.worker.action_alerts(['first', 'last'], 'ack', 'note', 60, 'operator', ['west'])
        last.from_action.assert_called_once_with('ack', 'note', 60)
        self.assertIs(g.db, conn)
        conn.close.assert_not_called()

    def test_soft_deadline_stops_the_task_before_the_next_lookup(self):
        deadline = SoftTimeLimitExceeded()
        with (
            patch.object(Alert, 'find_by_id', side_effect=deadline) as lookup,
            patch.object(self.worker.db, 'rollback_bulk_item') as recover,
            self.assertRaises(SoftTimeLimitExceeded) as raised,
        ):
            self.worker.action_alerts(['timed-out', 'later'], 'ack', 'note', 60, 'operator', ['west'])
        self.assertIs(raised.exception, deadline)
        lookup.assert_called_once_with('timed-out', ['west'])
        recover.assert_not_called()

    def test_soft_deadline_escapes_hook_suppression_and_status_signal_translation(self):
        alert = Mock(is_suppressed=False)
        for strict in (False, True):
            current_app.config['PLUGINS_RAISE_ON_ERROR'] = strict
            for operation, stage in ((process_action, 'take_action'), (process_status, 'status_change'),
                                     (HookTrigger().process_status_change, 'status_change')):
                with self.subTest(strict=strict, operation=operation):
                    plugin = Mock()
                    deadline = SoftTimeLimitExceeded()
                    getattr(plugin, stage).side_effect = deadline
                    with patch('alerta.utils.api.plugins.routing', return_value=([plugin], {})), self.assertRaises(
                        SoftTimeLimitExceeded,
                    ) as raised:
                        operation(alert, 'ack', 'synthetic text')
                    self.assertIs(raised.exception, deadline)
                    getattr(plugin, stage).assert_called_once()

    def test_soft_deadline_in_custom_routing_does_not_select_fallback_plugins(self):
        registry = Plugins(legacy=False)
        registry.plugins['active'] = Mock()
        registry.rules = Mock(side_effect=SoftTimeLimitExceeded())
        with self.assertRaises(SoftTimeLimitExceeded) as raised:
            registry.routing(Mock())
        self.assertIs(raised.exception, registry.rules.side_effect)

    def test_lost_connection_stops_the_task_without_replaying_or_exposing_sql(self):
        self.worker.db = Backend()
        conn = g.db = Mock(closed=0)
        g.db_pid = os.getpid()
        conn.rollback.side_effect = psycopg2.InterfaceError('private socket detail')
        with patch.object(Alert, 'find_by_id', side_effect=psycopg2.Error('private query')) as lookup, \
                self.assertRaises(DatabaseUnavailable) as raised:
            self.worker.action_alerts(['first', 'last'], 'ack', 'note', 60, 'operator', ['west'])
        lookup.assert_called_once_with('first', ['west'])
        conn.rollback.assert_called_once_with()
        self.assertNotIn('private', str(raised.exception))


class BulkWorkerContextTest(unittest.TestCase):
    def test_cold_producer_reuses_the_active_flask_app(self):
        producer = Flask(__name__)
        producer.config.update(CELERY_RESULT_BACKEND='test-results', CELERY_BROKER_URL='test-broker')

        class Task:
            def __call__(self):
                return current_app._get_current_object()

        queue = SimpleNamespace(conf={}, Task=Task)
        with (
            producer.test_request_context('/_bulk/alerts/action'),
            patch('alerta.app.create_app') as bootstrap,
            patch('alerta.app.Celery', create=True, return_value=queue) as construct,
            patch('alerta.utils.format.register_custom_serializer'),
        ):
            bound_queue = create_celery_app()

        bootstrap.assert_not_called()
        construct.assert_called_once_with(producer.name, backend='test-results', broker='test-broker')
        # The task must retain the concrete app even after the producer request is gone.
        self.assertIs(bound_queue.Task()(), producer)

    def test_forwarder_with_no_destinations_accepts_a_worker_action(self):
        app = Flask(__name__)
        alert = Mock(id='queued')
        forwarder = Forwarder()
        with app.app_context(), patch.object(forwarder, 'get_config', return_value=[]):
            self.assertIs(forwarder.take_action(alert, 'ack', 'operator text'), alert)

    def test_forwarder_preserves_deadline_during_outbound_action(self):
        app = Flask(__name__)
        app.config['BASE_URL'] = 'https://local.example'
        forwarder = Forwarder()
        deadline = SoftTimeLimitExceeded()
        with (
            app.test_request_context('/alert/id/action'),
            patch.object(forwarder, 'get_config', return_value=[('https://peer.example', {}, ['actions'])]),
            patch('alerta.plugins.forwarder.Client') as client,
            self.assertRaises(SoftTimeLimitExceeded) as raised,
        ):
            client.return_value.action.side_effect = deadline
            forwarder.take_action(Mock(id='queued'), 'ack', 'text')
        self.assertIs(raised.exception, deadline)
        client.return_value.action.assert_called_once_with('queued', 'ack', 'text')

    def test_http_action_with_own_loop_header_is_rejected_even_with_no_destinations(self):
        app = Flask(__name__)
        app.config['BASE_URL'] = 'https://local.example'
        headers = {'X-Alerta-Loop': 'https://upstream.example,https://local.example'}
        forwarder = Forwarder()
        with (
            app.test_request_context('/alert/id/action', headers=headers),
            patch.object(forwarder, 'get_config', return_value=[]),
            self.assertRaises(ForwardingLoop),
        ):
            forwarder.take_action(Mock(id='id'), 'ack', 'operator text')
