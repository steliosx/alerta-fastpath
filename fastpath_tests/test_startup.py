import os
import tempfile
import unittest
from collections import OrderedDict
from pathlib import Path
from unittest.mock import Mock, patch

from click.testing import CliRunner
from flask.cli import cli as flask_cli

import alerta
from alerta.app import db, plugins, qb
from alerta.auth.utils import create_token
from alerta.commands import cli
from alerta.database.base import Database
from alerta.fastpath import create_app
from alerta.models.alert import Alert
from alerta.utils.api import process_alert


class StartupTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.conf = Path(directory.name) / 'alertad.conf'
        self.conf.write_text(
            "DATABASE_URL = 'postgresql:///fastpath_test'\n"
            "DATABASE_RAISE_ON_ERROR = True\n"
            "AUTH_REQUIRED = True\n"
            "ALLOW_READONLY = False\n"
            "SECRET_KEY = 'unit-test-only-not-for-deployment'\n"
            "DEBUG = False\n"
            "PLUGINS = []\n"
            "AUTH_PROVIDER = 'basic'\n"
        )
        self.start_patch(patch.dict(os.environ, {'ALERTA_SVR_CONF_FILE': str(self.conf)}, clear=True))
        self.init_db = self.start_patch(patch.object(db, 'init_db'))
        self.start_patch(patch.object(qb, 'init_app'))
        self.start_patch(patch.object(plugins, 'plugins', OrderedDict()))
        self.start_patch(patch.object(plugins, 'rules', None))

    def start_patch(self, patcher):
        self.addCleanup(patcher.stop)
        return patcher.start()

    def test_configuration_checks_precede_database_initialization(self):
        for key, values in (
            ('DATABASE_URL', [None, '', 'mongodb://example.invalid/test', 'postgresql+other://db/test']),
            ('DATABASE_RAISE_ON_ERROR', [False, 'True', 1]),
            ('AUTH_REQUIRED', [False, 'False', 1]),
            ('ALLOW_READONLY', [True, 'False']),
            ('SECRET_KEY', [None, '', '  ', 'changeme', ' ChangeMe ', 'x' * 31,
                            '\t' + 'é' * 15 + 'a' + '\n', '\udcff' + 'x' * 32]),
            ('DEBUG', [True, 'False']),
        ):
            for value in values:
                with self.subTest(key=key, value=value):
                    with self.assertRaisesRegex(RuntimeError, key):
                        create_app({key: value})
                    self.init_db.assert_not_called()

    def test_signing_secret_accepts_32_utf8_bytes_and_preserves_its_value(self):
        for secret in ('x' * 32, '  ' + 'é' * 16 + '\t'):
            with self.subTest(secret=secret):
                app = create_app({'SECRET_KEY': secret})
                self.assertEqual(app.config['SECRET_KEY'], secret)
                self.init_db.assert_called_with(app)

    def test_failed_database_initialization_stops_worker(self):
        with patch('alerta.app.db', Database()), patch(
            'alerta.database.backends.postgres.Backend.create_engine',
            side_effect=RuntimeError('test schema initialization failed'),
        ) as initialize:
            with self.assertRaisesRegex(RuntimeError, 'test schema initialization failed'):
                create_app()
        initialize.assert_called_once()
        self.assertIs(initialize.call_args.kwargs['raise_on_error'], True)

    def test_environment_overrides_configuration_file(self):
        for key, value in (
            ('DATABASE_URL', 'mongodb://unused.invalid/test'),
            ('SECRET_KEY', 'changeme'),
            ('DEBUG', 'on'),
            ('AUTH_REQUIRED', 'false'),
        ):
            with self.subTest(key=key), patch.dict(os.environ, {key: value}):
                with self.assertRaisesRegex(RuntimeError, key):
                    create_app()
                self.init_db.assert_not_called()

    def test_programmatic_override_is_checked_after_environment(self):
        with patch.dict(os.environ, {'AUTH_REQUIRED': 'true'}):
            with self.assertRaisesRegex(RuntimeError, 'AUTH_REQUIRED'):
                create_app({'AUTH_REQUIRED': False})
        self.init_db.assert_not_called()

    def test_protected_routes_require_auth_and_readiness_is_public(self):
        app = create_app({'ALLOW_APPENGINE_CRON': True})
        self.init_db.assert_called_once_with(app)
        self.assertFalse(app.config['ALLOW_APPENGINE_CRON'])
        client = app.test_client()
        self.assertEqual(client.get('/alerts').status_code, 401)
        with patch('alerta.management.views.db') as probe_db:
            probe_db.is_alive = True
            self.assertEqual(client.get('/management/gtg').status_code, 200)
            probe_db.is_alive = False
            self.assertEqual(client.get('/management/gtg').status_code, 503)

    def test_protected_success_and_refusal_cannot_be_stored(self):
        app = create_app()
        with app.test_request_context('/'):
            token = create_token('operator', 'Operator', 'operator', 'basic', [], ['read:management']).tokenize()
        client = app.test_client()
        for headers, status in (({'Authorization': f'Bearer {token}'}, 200), ({}, 401)):
            with self.subTest(status=status):
                response = client.get('/management/manifest', headers=headers)
                self.assertEqual(response.status_code, status)
                self.assertEqual(response.headers.getlist('Cache-Control'), ['private, no-store'])

    def test_cli_run_serves_the_fastpath_app(self):
        with patch('flask.cli.run_simple') as serve:
            result = CliRunner().invoke(cli, ['run', '--port', '5052'])
        self.assertEqual(result.exit_code, 0, result.output or str(result.exception))
        serve.assert_called_once()
        host, port, app = serve.call_args.args
        self.assertEqual((host, port), ('127.0.0.1', 5052))
        self.assertFalse(app.debug)
        self.assertFalse(serve.call_args.kwargs['use_debugger'])
        self.assertEqual(app.test_client().get('/alerts').headers['Cache-Control'], 'private, no-store')
        self.init_db.assert_called_once_with(app)

    def test_flask_autodiscovery_uses_fastpath(self):
        self.assertIs(alerta.create_app, create_app)
        for args, env, message in (
            (['--app', 'alerta', 'run'], {'AUTH_REQUIRED': 'false'}, 'AUTH_REQUIRED'),
            (['--app', 'alerta', 'run', '--debug'], {}, 'DEBUG'),
            (['--app', 'alerta', 'run', '--debugger'], {}, 'debugger'),
        ):
            with self.subTest(args=args, env=env), patch.dict(os.environ, env), patch('flask.cli.run_simple') as serve:
                result = CliRunner().invoke(flask_cli, args)
                self.assertNotEqual(result.exit_code, 0)
                self.assertIn(message, result.output + str(result.exception))
                self.init_db.assert_not_called()
                serve.assert_not_called()

    def test_cli_can_still_provision_an_administrator(self):
        email = 'operator@example.org'
        with patch('alerta.commands.generate_password_hash', return_value='test-hash'), patch(
            'alerta.commands.User.create', return_value=Mock(id='test-user')
        ) as create_user:
            result = CliRunner().invoke(cli, ['user', '--email', email], env={'ADMIN_USERS': email},
                                        input='test-password\n')
        self.assertEqual(result.exit_code, 0, result.output or str(result.exception))
        self.assertIn('test-user', result.output)
        create_user.assert_called_once()
        self.assertFalse(self.init_db.call_args.args[0].blueprints)

    def test_cli_run_rejects_insecure_config_and_debug_options_before_database(self):
        for args, env, message in (
            (['run'], {'AUTH_REQUIRED': 'false'}, 'AUTH_REQUIRED'),
            (['run'], {'FLASK_DEBUG': '1'}, 'debug'),
            (['--debug', 'run'], {}, 'debug'),
            (['run', '--debug'], {}, 'debug'),
            (['run', '--debugger'], {}, 'debug'),
            (['run'], {'FLASK_RUN_DEBUGGER': '1'}, 'debug'),
        ):
            with self.subTest(args=args, env=env), patch.dict(os.environ, env), patch('flask.cli.run_simple') as serve:
                result = CliRunner().invoke(cli, args)
                self.assertNotEqual(result.exit_code, 0)
                self.assertIn(message, result.output + str(result.exception))
                self.init_db.assert_not_called()
                serve.assert_not_called()

    def test_receiver_size_limit_precedes_authentication_and_honors_lower_app_limit(self):
        for configured, maximum in ((None, 262144), (512, 512)):
            with self.subTest(maximum=maximum):
                app = create_app({'MAX_CONTENT_LENGTH': configured})
                with patch('alerta.auth.decorators.HmacAuth.authenticate') as authenticate:
                    response = app.test_client().post('/webhooks/zabbix', data=b'x' * (maximum + 1),
                                                      headers={'Authorization': 'Hawk example'},
                                                      content_type='application/json')
                    self.assertEqual(response.status_code, 413)
                    authenticate.assert_not_called()

    def test_custom_python_plugin_receives_site_config_in_both_hooks(self):
        plugin = Mock()
        plugin.pre_receive.side_effect = lambda alert, **kwargs: alert
        plugin.post_receive.return_value = None
        ep = Mock()
        ep.name = 'site_plugin'
        ep.load.return_value = lambda: plugin

        def entry_points(*, group, **filters):
            return [ep] if group == 'alerta.plugins' else []

        with patch('alerta.utils.plugin._entry_points', side_effect=entry_points):
            app = create_app({
                'DATABASE_URL': 'postgres://localhost/fastpath_test',
                'PLUGINS': ['site_plugin'],
                'SITE_PLUGIN_SETTING': 'example',
            })
        alert = Mock(spec=Alert)
        alert.is_suppressed = False
        alert.is_duplicate.return_value = False
        alert.is_correlated.return_value = False
        alert.create.return_value = alert
        with app.app_context():
            self.assertIs(process_alert(alert), alert)
        plugin.pre_receive.assert_called_once_with(alert, config=app.config)
        plugin.post_receive.assert_called_once_with(alert, config=app.config)
        self.assertEqual(app.config['SITE_PLUGIN_SETTING'], 'example')
