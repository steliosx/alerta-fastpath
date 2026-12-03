import unittest
from types import SimpleNamespace
from unittest.mock import patch

from flask import Flask, g

from alerta.exceptions import ApiError
from alerta.views.alerts import get_alert


class OperatorReadbackTests(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.config['FASTPATH_OPERATOR_CONSOLE'] = True
        self.app.register_error_handler(ApiError, lambda exc: (exc.message, exc.code))
        view = get_alert
        while hasattr(view, '__wrapped__'):
            view = view.__wrapped__
        self.app.add_url_rule('/alert/<alert_id>', view_func=view)

        @self.app.before_request
        def principal():
            g.customers = ['west']

        self.client = self.app.test_client()
        self.lookup = self.enterContext(patch('alerta.views.alerts.Alert.find_by_id'))
        self.detail = dict(id='site-legacy-01', resource='desk', status='ack', updateTime=None,
                           history=[{'text': 'long synthetic note'}], attributes={'sensor': 'one'})
        self.lookup.return_value = SimpleNamespace(serialize=self.detail)

    def test_fresh_exact_read_includes_only_fields_the_desk_uses(self):
        url = '/alert/site-legacy-01?view=operator-ack'
        result = self.client.get(url)
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json['alert'], {k: self.detail[k] for k in ('id', 'resource', 'status', 'updateTime')})
        self.lookup.assert_called_once_with('site-legacy-01', ['west'])
        self.detail.update(status='open', updateTime='2026-12-01T17:25:11.299Z')
        second = self.client.get(url)
        self.assertEqual(second.json['alert']['status'], 'open')
        self.assertEqual(second.json['alert']['updateTime'], self.detail['updateTime'])
        self.assertEqual(self.lookup.call_count, 2)

    def test_existing_detail_when_disabled_or_unrequested(self):
        self.assertEqual(self.client.get('/alert/site-legacy-01').json['alert'], self.detail)
        self.assertEqual(self.client.get('/alert/site-legacy-01?view=else').json['alert'], self.detail)
        self.app.config['FASTPATH_OPERATOR_CONSOLE'] = False
        self.assertEqual(self.client.get('/alert/site-legacy-01?view=operator-ack').json['alert'], self.detail)

    def test_aliases_denied_and_site_redaction_preserved(self):
        denied = self.client.get('/alert/site-legacy?view=operator-ack')
        self.assertEqual(denied.status_code, 404)
        self.assertNotIn(b'long synthetic note', denied.data)
        del self.detail['resource']
        self.detail['status'] = 'custom-onhold'
        result = self.client.get('/alert/site-legacy-01?view=operator-ack').json['alert']
        self.assertNotIn('resource', result)
        self.assertEqual(result['status'], 'custom-onhold')
        self.lookup.return_value = None
        self.assertEqual(self.client.get('/alert/site-legacy-01?view=operator-ack').status_code, 404)
