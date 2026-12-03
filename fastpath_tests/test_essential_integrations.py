import unittest
from unittest.mock import MagicMock, Mock, patch

from flask import Flask

from alerta import settings
from alerta.app import alarm_model, custom_webhooks
from alerta.plugins.essential_outbound import NotificationWebhook
from alerta.webhooks.custom import _minimal_receipt
from alerta.webhooks.essential import GenericMapper, ZabbixReceiver

PROFILE = {'fields': {'resource': 'object.name', 'event': 'alarm', 'severity': 'level'},
           'service': 'Backup', 'severities': {'Failed': 'major', 'OK': 'normal'}}


class IntegrationsTest(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.config.from_object(settings)
        self.app.extensions['fastpath_integrations'] = True
        self.ctx = self.app.test_request_context()
        self.ctx.push()
        self.addCleanup(self.ctx.pop)
        alarm_model.init_app(self.app)

    def test_minimal_return_preference_is_explicit_and_unambiguous(self):
        for header in ('return=minimal', 'RETURN = "minimal"', 'wait=1, return=minimal; x=1',
                       'note="a,b", return=minimal'):
            self.assertTrue(_minimal_receipt(header), header)
        for header in ('', 'return=representation', 'return=minimal, return=representation',
                       'note="a,return=minimal"', 'other=x; return=minimal', 'return=minimality',
                       '"return=minimal"', 'return=MINIMAL', '"return=minimal"; extension=1',
                       'note="unfinished, return=minimal', 'return="minimal;other"'):
            self.assertFalse(_minimal_receipt(header), header)

    def test_registry_skips_entry_points_and_preserves_legacy_registry(self):
        old = dict(custom_webhooks.webhooks)
        with patch('alerta.utils.webhook._entry_points', side_effect=AssertionError):
            custom_webhooks.register(self.app)
        self.assertEqual(set(custom_webhooks.for_request()), {'zabbix', 'generic'})
        self.assertEqual(custom_webhooks.webhooks, old)

    def test_zabbix_alarm_and_recovery_keep_identity(self):
        receiver = ZabbixReceiver()
        event = dict(host='h', trigger_id='32', event_id='50', event_value='1', event_nseverity='5',
                     customer='foreign', attributes={'source_system': 'zabbix'})
        opened = receiver.incoming('', {}, event)
        closed = receiver.incoming('', {}, dict(event, event_value=0, event_id=51))
        self.assertEqual((opened.resource, opened.event), (closed.resource, closed.event))
        self.assertEqual((opened.severity, closed.severity), ('critical', 'normal'))
        self.assertIsNone(opened.customer)
        self.assertNotIn('source_system', opened.attributes)
        for value in (True, '01', 2):
            with self.assertRaises(ValueError):
                receiver.incoming('', {}, dict(event, event_value=value))

    def test_generic_mapping_fails_closed_before_dispatch(self):
        mapper = GenericMapper({'veeam': PROFILE})
        event = {'object': {'name': 'node'}, 'alarm': 'backup', 'level': 'Failed', 'customer': 'other'}
        alerts = mapper.incoming('veeam', {}, [event, dict(event, level='OK')])
        self.assertEqual([x.severity for x in alerts], ['major', 'normal'])
        self.assertIsNone(alerts[0].customer)
        for invalid in ([event] * 33, [], [event, {}], dict(event, level='injected')):
            with self.assertRaises(ValueError):
                mapper.incoming('veeam', {}, invalid)
        with self.assertRaises(ValueError):
            GenericMapper({'veeam': dict(PROFILE, fields=dict(PROFILE['fields'], customer='tenant'))})

    def test_outbound_is_scoped_bounded_and_disables_redirects_and_cookies(self):
        with self.assertRaises(ValueError):
            NotificationWebhook({'east': {'url': 'http://example.invalid'}})
        with self.assertRaises(ValueError):
            NotificationWebhook({'east': {'url': 'https://example.invalid', 'ca_bundle': False}})
        hook = NotificationWebhook({'east': {'url': 'https://example.invalid', 'bearer': 'dummy'}})
        alert = Mock(customer='west', id='id', status='open', last_receive_id='receipt',
                     resource='r', event='e', severity='major', duplicate_count=0)
        with patch('alerta.plugins.essential_outbound._NotificationSession') as constructor:
            session = constructor.return_value
            response = MagicMock()
            response.headers = {'Content-Length': '0'}
            response.status_code = 200
            session.post.return_value.__enter__.return_value = response
            hook.post_receive(alert, stored_notification=hook.snapshot(alert))
            constructor.assert_not_called()
            alert.customer = 'east'
            hook.post_receive(alert, stored_notification=hook.snapshot(alert))
            hook.post_receive(alert, stored_notification=hook.snapshot(alert))
            constructor.assert_called_once()
            self.assertFalse(session.trust_env)
            self.assertEqual(session.cookies.clear.call_count, 2)
            self.assertEqual(response.raw.read.call_count, 2)
            self.assertEqual(session.post.call_args.kwargs['headers'], {'Authorization': 'Bearer dummy'})
            self.assertFalse(session.post.call_args.kwargs['allow_redirects'])
            self.assertIs(session.post.call_args.kwargs['verify'], True)

    def test_site_hook_cannot_redirect_stored_receipt_or_metadata(self):
        from alerta.app import plugins
        from alerta.exceptions import ApiError
        from alerta.models.alert import Alert
        from alerta.utils.api import process_alert

        stored = Alert('host', 'alarm', id='east-id', customer='east', last_receive_id='east-receipt')
        webhook = NotificationWebhook({'east': {'url': 'https://east.invalid/events'},
                                      'west': {'url': 'https://west.invalid/events'}})
        self.app.extensions['fastpath_outbound'] = webhook

        class SiteHook:
            name = 'rewrite'

            def post_receive(self, alert, **kwargs):
                alert.customer, alert.id, alert.last_receive_id = 'west', 'west-id', 'west-receipt'
                return alert

        with patch('alerta.utils.api._store_alert', return_value=stored), patch.object(
                plugins, 'routing', side_effect=[([], {}), ([SiteHook(), webhook], {})]), patch(
                'alerta.plugins.essential_outbound._NotificationSession') as session, patch(
                'alerta.utils.api._persist_post_receive') as write_metadata:
            session.return_value.post.return_value.__enter__.return_value.status_code = 204
            with self.assertRaisesRegex(ApiError, 'stored alert identity'):
                process_alert(stored)
            call = session.return_value.post.call_args
            self.assertEqual(call.args[0], 'https://east.invalid/events')
            self.assertEqual((call.kwargs['json']['id'], call.kwargs['json']['lastReceiveId']),
                             ('east-id', 'east-receipt'))
            write_metadata.assert_not_called()

    def test_receiver_audit_excludes_url_query_content_and_original_message(self):
        from flask import Request, request
        from alerta.utils.audit import AuditTrail
        from alerta.webhooks import webhooks
        self.app.register_blueprint(webhooks)
        with self.app.test_request_context('/webhooks/generic/sensitive?api-key=credential', method='POST',
                                           json={'nested': {'sensitive-body': True}}), patch.object(
                Request, 'get_json', side_effect=AssertionError('receiver audit must not parse body')):
            import json
            record = json.loads(AuditTrail._fmt(self.app, 'write', 'alert-rejected', 'sensitive-text',
                                                'operator', ['east'], ['write:webhooks'], 'alert-id', 'alert',
                                                request, detail='sensitive-extra'))
        self.assertEqual(record['request']['url'], '/webhooks/<webhook>/<path:path>')
        self.assertEqual((record['request']['args'], record['request']['data']), ({}, None))
        self.assertEqual(record['resource']['id'], 'alert-id')
        self.assertNotRegex(str(record), 'credential|sensitive')

    def test_redirect_response_is_never_consumed_or_followed(self):
        from requests import Response
        from alerta.plugins.essential_outbound import _NotificationSession
        session = _NotificationSession()
        self.addCleanup(session.close)
        redirect = Response()
        redirect.status_code = 302
        redirect.headers['Location'] = 'https://other.invalid'
        redirect.raw = Mock(_original_response=None)
        redirect.url = 'https://test.invalid'
        with patch.object(session.adapters['https://'], 'send', return_value=redirect):
            response = session.post(redirect.url, json={}, stream=True, allow_redirects=False)
            self.assertIsNone(response.next)
        redirect.raw.read.assert_not_called()
        redirect.raw.stream.assert_not_called()
