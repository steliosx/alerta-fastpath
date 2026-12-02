"""Worker-local batching, hook dispatch and instrumentation boundaries."""
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

from flask import Flask

from alerta.models.metrics import Timer, configure_timer_batches, flush_local_timers
from alerta.utils.api import _invoke_hook


class WorkerMetricsTest(unittest.TestCase):
    def test_batches_are_additive_and_fork_and_app_isolated(self):
        app = Flask(__name__)
        app.config['FASTPATH_TIMER_BATCH_SIZE'] = 8
        configure_timer_batches(app)
        other = Flask('other')
        other.config.update(app.config)
        configure_timer_batches(other)
        batches = app.extensions['alerta.timer_batches']
        with patch('alerta.models.metrics.db.update_timer') as update:
            with ThreadPoolExecutor(max_workers=4) as threads:
                list(threads.map(lambda i: batches.record(Timer('a', 'b', count=1, total_time=i)), range(21)))
            with patch('alerta.models.metrics.os.getpid', return_value=os.getpid() + 1):
                batches.flush()
            with other.app_context():
                flush_local_timers()
            self.assertEqual(update.call_count, 2)
            with app.app_context():
                flush_local_timers()
                flush_local_timers()
            samples = [call.args[0] for call in update.call_args_list]
            self.assertEqual(sorted(sample.count for sample in samples), [5, 8, 8])
            self.assertEqual(sum(sample.total_time for sample in samples), sum(range(21)))

    def test_bounded_option_and_failed_commit_never_replayed(self):
        app = Flask(__name__)
        for value in [True, 0, -1, 2.5, '1.7', '9000']:
            app.config['FASTPATH_TIMER_BATCH_SIZE'] = value
            with self.assertRaisesRegex(ValueError, 'FASTPATH_TIMER_BATCH_SIZE'):
                configure_timer_batches(app)
        app.config['FASTPATH_TIMER_BATCH_SIZE'] = 1
        configure_timer_batches(app)
        self.assertNotIn('alerta.timer_batches', app.extensions)
        app.config['FASTPATH_TIMER_BATCH_SIZE'] = '2'
        configure_timer_batches(app)
        batches = app.extensions['alerta.timer_batches']
        with patch('alerta.models.metrics.db.update_timer', side_effect=RuntimeError('unknown commit')) as update:
            batches.record(Timer('a', 'b', count=1))
            with self.assertRaisesRegex(RuntimeError, 'unknown commit'):
                batches.record(Timer('a', 'b', count=1))
            batches.flush()
            self.assertEqual(update.call_count, 1)

    def test_hook_traces_one_invocation_and_supports_legacy_signature(self):
        app = Flask(__name__)
        app.config['FASTPATH_HOOK_TIMING'] = True
        sent = Mock()

        class Modern:
            name = 'outbound'

            def post_receive(self, alert, config):
                sent()
                raise TypeError('downstream type error')

        class Legacy:
            name = 'site'

            def post_receive(self, alert):
                return alert

        with app.app_context(), self.assertLogs(app.logger, 'INFO') as logs:
            with self.assertRaisesRegex(TypeError, 'downstream type error'):
                _invoke_hook(Modern(), 'post_receive', 'alert', config={'secret': 'private_value'})
            self.assertEqual(_invoke_hook(Legacy(), 'post_receive', 'alert', config={}), 'alert')
        sent.assert_called_once_with()
        self.assertEqual(len(logs.output), 2)
        self.assertIn('outcome=raised', logs.output[0])
        self.assertIn('outcome=returned', logs.output[1])
        self.assertNotIn('private_value', str(logs.output))
