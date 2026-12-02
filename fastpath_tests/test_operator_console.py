import unittest
from unittest.mock import patch

from flask import Flask, g

from alerta.auth.decorators import permission
from alerta.models.enums import Scope
from alerta.views.operator import changes, operator


class OperatorWindowTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask('alerta')
        self.app.config.update(SECRET_KEY='synthetic-operator-test-key', AUTO_REFRESH_INTERVAL=5000)
        self.app.register_blueprint(operator)
        self.rows = [{'id': 'one', 'status': 'open', 'resource': 'host'}]
        self.login, self.customers = 'operator', ['A']
        def principal():
            g.login, g.customers, g.scopes = self.login, self.customers, ['read:alerts']
        self.app.before_request(principal)
        # This tests reconciliation after authentication. Real route authentication,
        # signing in and acknowledging, is exercised by the PostgreSQL browser driver.
        self.app.view_functions['operator.changes'] = changes.__wrapped__
        self.client = self.app.test_client()
        self.page = patch('alerta.views.queue.queue_page', side_effect=self.query).start()
        self.addCleanup(patch.stopall)

    def query(self, params):
        self.assertEqual(params['page-size'], '10')
        return dict(alerts=self.rows, more=False, nextCursor=None, asOf='2026-01-01T00:00:00Z')

    def poll(self, snapshot=None, query=''):
        return self.client.post('/alerts/queue/changes' + query, json={'snapshot': snapshot})

    def test_snapshot_delta_removal_order_and_scope_reset(self):
        first = self.poll().json
        self.assertTrue(first['reset'])
        self.assertEqual(first['upserts'], self.rows)
        self.assertEqual(self.poll(first['snapshot']).status_code, 204)
        self.rows.append({'id': 'another', 'status': 'open', 'resource': 'other'})
        added = self.poll(first['snapshot']).json
        self.assertEqual(added['upserts'], self.rows[1:])
        self.rows.reverse()
        reordered = self.poll(added['snapshot']).json
        self.assertEqual(reordered['order'], ['another', 'one'])
        self.assertEqual(reordered['upserts'], [])
        self.rows[1]['status'] = 'ack'
        self.rows.pop(0)
        changed = self.poll(reordered['snapshot']).json
        self.assertEqual(changed['order'], ['one'])
        self.assertEqual(changed['upserts'], self.rows)
        for token in (None, 'malformed'):
            self.assertTrue(self.poll(token).json['reset'])
        self.assertTrue(self.poll(changed['snapshot'], '?severity=major').json['reset'])
        self.login = 'other'
        self.assertTrue(self.poll(changed['snapshot']).json['reset'])
        self.login, self.customers = 'operator', ['B']
        self.rows = []
        refreshed = self.poll(changed['snapshot']).json
        self.assertTrue(refreshed['reset'])
        self.assertEqual(refreshed['order'], [])
        self.assertEqual(refreshed['upserts'], [])

    def test_console_shell_contains_no_inline_script_or_credential(self):
        reply = self.client.get('/operator/')
        self.assertEqual(reply.status_code, 200)
        self.assertIn(b'/static/operator/console.js', reply.data)
        self.assertIn("frame-ancestors 'none'", reply.headers['Content-Security-Policy'])

    def test_invalid_api_key_error_does_not_echo_the_key(self):
        @self.app.get('/test-protected')
        @permission(Scope.read_alerts)
        def protected():
            return 'ok'
        from alerta.exceptions import ApiError
        self.app.register_error_handler(ApiError, lambda e: (e.message, e.code))
        with patch('alerta.models.key.ApiKey.verify_key', return_value=None):
            reply = self.client.get('/test-protected', headers={'Authorization': 'Key invalid_private_value'})
        self.assertEqual(reply.status_code, 401)
        self.assertNotIn(b'invalid_private_value', reply.data)
