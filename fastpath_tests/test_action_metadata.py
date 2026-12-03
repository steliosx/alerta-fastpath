import unittest
from unittest.mock import Mock, patch

from blinker import Signal
from flask import Flask

from alerta.app import hooks
from alerta.database.backends.postgres import Backend
from alerta.models.alert import Alert
from alerta.plugins.forwarder import Forwarder
from alerta.utils.api import action_metadata_snapshot, action_metadata_unchanged, process_action
from alerta.utils.hooks import send_action_status
from alerta.utils.plugin import Plugins


class ActionMetadataTest(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.app.config.from_object('alerta.settings')
        self.app.config['FASTPATH_SKIP_UNCHANGED_ACTION_METADATA'] = True
        self.enterContext(self.app.test_request_context('/'))
        self.registry = Plugins(legacy=False)
        self.registry.config = self.app.config
        self.registry.plugins['forwarder'] = Forwarder()
        self.app.extensions['fastpath_plugins'] = self.registry
        self.signal = Signal()
        self.signal.connect(hooks.process_status_change)
        self.enterContext(patch('alerta.utils.hooks.status_change_hook', self.signal))
        self.enterContext(patch('alerta.models.alert.alarm_model.is_suppressed', return_value=False))
        self.readback = self.enterContext(patch('alerta.utils.api.db')).action_metadata_matches
        self.readback.return_value = True
        self.database = self.enterContext(patch('alerta.models.alert.db'))
        self.alert = Alert('node', 'load', id='723c969e-9cbe-40a0-95df-f8c76a339fe7', customer='west',
                           tags=['server'], attributes={'nested': {'on': True}})
        self.database.update_attributes.side_effect = lambda aid, old, attrs: dict(attrs)

    def test_default_hooks_keep_results_and_skip_confirmed_writes_at_both_stages(self):
        self.assertEqual(process_action(self.alert, 'ack', 'test', 60), (self.alert, 'ack', 'test', 60))
        self.assertEqual(send_action_status(self.alert, 'ack', 'test')[0][1], (self.alert, 'ack', 'test'))
        self.assertEqual(self.readback.call_count, 2)
        self.database.update_tags.assert_not_called()
        self.database.tag_alert.assert_not_called()
        self.database.update_attributes.assert_not_called()

    def test_default_setting_and_direct_status_signal_keep_their_writes(self):
        self.app.config['FASTPATH_SKIP_UNCHANGED_ACTION_METADATA'] = False
        process_action(self.alert, 'ack', 'test', 60)
        self.database.update_tags.assert_called_once()
        self.app.config['FASTPATH_SKIP_UNCHANGED_ACTION_METADATA'] = True
        self.signal.send(self.alert, status='ack', text='test')
        self.database.tag_alert.assert_called_once()
        self.assertEqual(self.database.update_attributes.call_count, 2)
        self.readback.assert_not_called()

    def test_failed_readback_falls_through_to_original_missing_row_failure(self):
        self.readback.return_value = False
        self.database.update_attributes.side_effect = AttributeError('no row')
        with self.assertRaisesRegex(AttributeError, 'no row'):
            send_action_status(self.alert, 'ack', 'test')
        self.database.tag_alert.assert_called_once()
        self.database.update_attributes.assert_called_once()

    def test_custom_plugins_and_extra_signal_receivers_keep_legacy_calls(self):
        class SiteForwarder(Forwarder):
            def take_action(self, alert, action, text, **kwargs):
                alert.attributes['nested']['on'] = 1
                return alert

        self.registry.plugins['forwarder'] = SiteForwarder()
        process_action(self.alert, 'ack', 'test', 60)
        self.assertIs(type(self.database.update_attributes.call_args.args[-1]['nested']['on']), int)
        self.database.update_tags.assert_called_once()
        self.registry.plugins['forwarder'] = Forwarder()
        site_receiver = Mock()
        self.signal.connect(site_receiver)
        send_action_status(self.alert, 'ack', 'test')
        self.database.tag_alert.assert_called_once()
        site_receiver.assert_called_once_with(self.alert, status='ack', text='test')
        self.readback.assert_not_called()

    def test_custom_routing_models_and_values_requiring_normalization_use_fallback(self):
        class SiteAlert(Alert):
            pass

        self.assertIsNone(action_metadata_snapshot(SiteAlert('node', 'load')))
        self.registry.rules = lambda *args: []
        self.assertIsNone(action_metadata_snapshot(self.alert))
        self.registry.rules = None
        self.alert.tags = ['server', 'server']
        self.assertIsNone(action_metadata_snapshot(self.alert))
        self.alert.tags = ['server']
        self.alert.attributes['unset'] = None
        self.assertIsNone(action_metadata_snapshot(self.alert))

    def test_nested_type_or_identity_change_disables_shortcut(self):
        before = action_metadata_snapshot(self.alert)
        self.assertIsNotNone(before)
        self.alert.attributes['nested']['on'] = 1
        self.assertFalse(action_metadata_unchanged(self.alert, before))
        self.alert.attributes['nested']['on'] = True
        self.alert.customer = 'east'
        self.assertFalse(action_metadata_unchanged(self.alert, before))
        self.readback.assert_not_called()

    def test_postgres_guard_rechecks_actual_tenant_tags_and_attributes(self):
        class SiteBackend(Backend):
            pass

        self.assertFalse(SiteBackend().action_metadata_matches(self.alert))
        backend = Backend()
        with patch.object(backend, '_fetchone', side_effect=[(1,), None]) as fetch, \
                patch.object(backend, '_commit_statement') as commit:
            self.assertTrue(backend.action_metadata_matches(self.alert))
            sql, args = fetch.call_args.args
            self.assertIn('customer IS NOT DISTINCT FROM %(customer)s', sql)
            self.assertIn('tags=%(tags)s', sql)
            self.assertIn('attributes=%(attrs)s', sql)
            self.assertIn('NOT EXISTS', sql)
            self.assertEqual((args['id'], args['customer'], args['tags'], args['attrs']),
                             (self.alert.id, 'west', self.alert.tags, self.alert.attributes))
            self.assertFalse(backend.action_metadata_matches(self.alert))
            self.alert.id = self.alert.id[:8]
            self.assertFalse(backend.action_metadata_matches(self.alert))
            self.assertEqual(fetch.call_count, 2)
            commit.assert_called_once()
