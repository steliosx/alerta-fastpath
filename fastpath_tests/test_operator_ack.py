import unittest
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

from blinker import Signal
from flask import Flask, g
from psycopg2.errors import LockNotAvailable

from alerta.database.backends.postgres.base import Backend
from alerta.database.base import Database
from alerta.exceptions import ApiError
from alerta.models.alarms import AlarmModel
from alerta.views import operator_ack as ack


ID = '4ba62f62-dd10-44b6-bfa2-057110aac171'
TOKEN = 'v2.1800000000.6c279a4f-028b-4742-a25c-ea29b68765f7'
BODY = {'action': 'ack'}


class IntentValidationTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)

    def parse(self, body, token=TOKEN):
        with self.app.test_request_context(method='PUT', json=body, headers={'Idempotency-Key': token}):
            return ack.parse_intent()

    def test_normalized_payload_and_strict_scope(self):
        self.assertEqual(self.parse(BODY), self.parse(dict(BODY, text='ack operator action')))
        for body in ({'action': 'close'}, dict(BODY, timeout=100), dict(BODY, text=None), ['ack'],
                     dict(BODY, text='a' * 513), dict(BODY, text='a\0b'), dict(BODY, text='\ud800')):
            with self.subTest(body=repr(body)), self.assertRaises(ApiError):
                self.parse(body)
        for token in ('', TOKEN.upper(), TOKEN * 2, TOKEN.replace('-4', '-1')):
            with self.subTest(token=token), self.assertRaises(ApiError):
                self.parse(BODY, token)

    def test_pre_transfer_format_is_retired_before_new_admission(self):
        with self.assertRaises(ApiError) as exc:
            self.parse(BODY, TOKEN[3:])
        self.assertEqual(exc.exception.code, 410)

    def test_invalid_clock_cannot_admit_or_recreate_old_intent(self):
        cur = Mock()
        cur.fetchone.return_value = (1800000000,)
        for issued in (1800000000 - ack.TTL, 1800000000 + ack.MAX_SKEW + 1):
            cur.reset_mock()
            with self.assertRaises(ApiError) as exc:
                ack.claim(cur, b'k', b'p', issued)
            self.assertEqual(exc.exception.code, 410)
            self.assertEqual(cur.execute.call_count, 1)

    def test_receipt_payload_mismatch_does_not_lock_or_change_original(self):
        cur = Mock()
        cur.fetchone.side_effect = [(1800000000,), (b'original',)]
        with self.assertRaises(ApiError) as exc:
            ack.claim(cur, b'k', b'changed', 1800000000)
        self.assertEqual(exc.exception.code, 409)
        self.assertEqual(cur.execute.call_count, 2)


class HookAdmissionTests(unittest.TestCase):
    def test_only_empty_builtin_registry_default_model_and_receivers_are_eligible(self):
        app = Flask(__name__)
        app.config['PLUGINS'] = []
        registry = ack.Plugins(legacy=False)
        app.extensions['fastpath_plugins'] = registry
        db = type('DatabaseImpl', (Backend, Database), {})()
        model = type('AlarmModelImpl', (ack.StateMachine, AlarmModel), {})()
        status, audit = Signal(), Signal()
        status.connect(ack.hooks.process_status_change)
        alert = object()
        with app.app_context(), patch.object(ack, 'db', db), patch.object(ack, 'alarm_model', model), \
                patch.object(ack, 'status_change_hook', status), patch.object(ack, 'write_audit_trail', audit):
            ack.ensure_local_hooks(alert)
            receiver = Mock()
            for signal, sender in ((status, alert), (audit, app)):
                with self.subTest(signal=signal):
                    with signal.connected_to(receiver, sender):
                        with self.assertRaises(ApiError):
                            ack.ensure_local_hooks(alert)
            for host, method in ((registry, '_route'), (ack.plugins, 'routing'), (db, 'set_alert')):
                with patch.object(host, method, new=receiver), self.assertRaises(ApiError):
                    ack.ensure_local_hooks(alert)
            registry.plugins['custom'] = receiver
            with self.assertRaises(ApiError):
                ack.ensure_local_hooks(alert)
            registry.plugins.clear()
            registry.rules = receiver
            with self.assertRaises(ApiError):
                ack.ensure_local_hooks(alert)
            registry.rules = None
            with patch.object(ack, 'alarm_model', object()), self.assertRaises(ApiError):
                ack.ensure_local_hooks(alert)
            with patch.object(ack, 'db', object()), self.assertRaises(ApiError):
                ack.ensure_local_hooks(alert)


class TransactionTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.config['FASTPATH_OPERATOR_REPLAY_ACK'] = True
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.conn = MagicMock()
        self.cur = self.conn.cursor.return_value.__enter__.return_value
        self.db = self.stack.enter_context(patch.object(ack, 'db'))
        self.db.get_db.return_value = self.conn
        self.alert = SimpleNamespace(id=ID, customer='west', status='open')
        self.find = self.stack.enter_context(patch.object(ack.Alert, 'find_by_id', return_value=self.alert))
        self.current = Mock(id=ID, customer='west', status='open')
        self.current.from_action.return_value = SimpleNamespace(id=ID, status='ack')
        self.stack.enter_context(patch.object(ack.Alert, 'from_db', return_value=self.current))
        self.claim = self.stack.enter_context(patch.object(ack, 'claim'))
        self.safe = self.stack.enter_context(patch.object(ack, 'ensure_local_hooks'))

    def put(self, login='operator', text=None):
        body = BODY if text is None else dict(BODY, text=text)
        with self.app.test_request_context(method='PUT', json=body, headers={'Idempotency-Key': TOKEN}):
            g.login, g.customers = login, ['west']
            return ack.replay_ack.__wrapped__(ID)

    def test_pending_then_completed_both_skip_action_and_history(self):
        def block(query, _):
            if 'NOWAIT' in query:
                raise LockNotAvailable()
        self.cur.execute.side_effect = block
        response, status = self.put()
        self.assertEqual((status, response.json['actionState']), (202, 'in_progress'))
        self.cur.execute.side_effect = None
        self.cur.fetchone.return_value = ('completed', 1800086400, 5000)
        response = self.put()
        self.assertEqual(response.json['actionState'], 'completed')
        self.current.from_action.assert_not_called()
        self.assertEqual(self.safe.call_count, 2)

    def test_identity_and_tenant_bind_key_and_payload_is_separate(self):
        self.cur.fetchone.return_value = ('completed', 1800086400, 5000)
        self.put()
        first = self.claim.call_args.args[1:3]
        self.put(text='other')
        second = self.claim.call_args.args[1:3]
        self.assertEqual(first[0], second[0])
        self.assertNotEqual(first[1], second[1])
        self.put('another')
        self.assertNotEqual(first[0], self.claim.call_args.args[1])
        self.alert.customer = 'east'
        self.put()
        self.assertEqual(first[0], self.claim.call_args.args[1])
        self.assertNotEqual(first[1], self.claim.call_args.args[2])

    def test_resumed_admission_rechecks_expiry_under_execution_lock(self):
        self.cur.fetchone.return_value = ('pending', 1800086400, 0)
        with self.assertRaises(ApiError) as exc:
            self.put()
        self.assertEqual(exc.exception.code, 410)
        self.current.from_action.assert_not_called()
        self.assertIn('clock_timestamp()', self.cur.execute.call_args.args[0])
        self.assertIn('FOR UPDATE NOWAIT', self.cur.execute.call_args.args[0])

    def test_missing_alert_and_unqualified_hook_refuse_before_claim(self):
        self.find.return_value = None
        with self.assertRaises(ApiError) as exc:
            self.put()
        self.assertEqual(exc.exception.code, 404)
        self.find.return_value = self.alert
        self.safe.side_effect = ApiError('unsupported hooks', 409)
        with self.assertRaises(ApiError):
            self.put()
        self.claim.assert_not_called()
        self.current.from_action.assert_not_called()

    def test_rollback_preserves_uncompleted_receipt_after_hook_failure(self):
        self.cur.fetchone.side_effect = [('pending', 1800086400, 5000), object(), (True,)]
        self.current.from_action.side_effect = RuntimeError('failed before commit')
        with self.assertRaises(RuntimeError):
            self.put()
        self.assertIs(self.conn.__exit__.call_args.args[0], RuntimeError)
        self.assertFalse(any('SET outcome' in c.args[0] for c in self.cur.execute.call_args_list))

    def test_normal_action_and_completion_share_one_transaction(self):
        self.cur.fetchone.side_effect = [('pending', 1800086400, 5000), object(), (True,)]
        response = self.put()
        self.assertEqual(response.json['actionState'], 'completed')
        self.current.from_action.assert_called_once_with('ack', 'ack operator action')
        self.assertEqual(self.db.atomic_desk_ack.call_count, 1)
        self.assertEqual(self.conn.__enter__.call_count, 2)
        self.assertIn('SET outcome', self.cur.execute.call_args.args[0])

    def test_rejected_transition_rolls_back_its_writes_then_stays_rejected_after_reopen(self):
        self.current.from_action.side_effect = ack.InvalidAction('state changed')
        self.cur.fetchone.side_effect = [('pending', 1800086400, 5000), object(), (True,),
                                       ('rejected', 1800086400, 4800)]
        response, status = self.put()
        self.assertEqual((response.json['actionState'], status), ('rejected', 409))
        statements = [c.args[0] for c in self.cur.execute.call_args_list]
        self.assertLess(statements.index('ROLLBACK TO SAVEPOINT operator_transition'),
                        statements.index('UPDATE fastpath_ack_receipts SET outcome = %s WHERE key = %s'))
        self.assertEqual(self.cur.execute.call_args.args[1][0], 'rejected')
        self.current.from_action.side_effect = None  # A fresh intent could now succeed.
        retry, status = self.put()
        self.assertEqual((retry.json, status), (response.json, 409))
        self.current.from_action.assert_called_once()

    def test_expiry_while_waiting_for_alert_row_stops_before_transition(self):
        self.cur.fetchone.side_effect = [('pending', 1800086400, 300), object(), (False,)]
        with self.assertRaises(ApiError) as exc:
            self.put()
        self.assertEqual(exc.exception.code, 410)
        self.current.from_action.assert_not_called()
        self.assertIn('300ms', self.cur.execute.call_args_list[1].args[1])

    def test_busy_alert_bounds_row_wait_and_preserves_pending_intent(self):
        self.cur.fetchone.side_effect = [('pending', 1800086400, 900000)]
        def busy(query, _):
            if 'SELECT * FROM alerts' in query:
                raise LockNotAvailable()
        self.cur.execute.side_effect = busy
        response, status, headers = self.put()
        self.assertEqual((response.json['actionState'], status, headers['Retry-After']), ('busy', 503, '1'))
        self.assertIn('5000ms', self.cur.execute.call_args_list[1].args[1])
        self.current.from_action.assert_not_called()

    def test_backend_defers_helper_commits_and_disables_prefix_matching(self):
        backend = Backend()
        with patch.object(backend, 'get_db', return_value=self.conn):
            with backend.atomic_desk_ack():
                self.assertEqual(backend._action_id_pattern(ID), ID)
                backend._commit_statement()
                self.conn.commit.assert_not_called()
            self.assertEqual(backend._action_id_pattern(ID), ID + '%')
            backend._commit_statement()
            self.conn.commit.assert_called_once()
