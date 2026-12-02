import unittest
from importlib.util import find_spec, module_from_spec
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

from flask import Flask

from alerta.exceptions import RejectException
from alerta.models.alert import Alert


class BulkWorkerTest(unittest.TestCase):
    def setUp(self):
        self.enterContext(Flask(__name__).app_context())
        # Load a private copy of the task body without creating a Celery or database connection.
        spec = find_spec('alerta.tasks')
        self.worker = module_from_spec(spec)
        decorator = SimpleNamespace(task=lambda function: function)
        with patch('alerta.app.create_celery_app', return_value=decorator):
            spec.loader.exec_module(self.worker)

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
        last = Mock(id='last', status='ack')
        last.from_action.return_value = last
        with (
            patch.object(Alert, 'find_by_id', side_effect=[rejected, partial, last]),
            patch.object(self.worker, 'process_action', side_effect=[
                RejectException('private action plugin detail'),
                (partial, 'ack', 'operator text', None),
                (last, 'ack', 'operator text', None),
            ]),
            patch.object(self.worker, 'process_status', side_effect=RuntimeError('private status plugin detail')),
            self.assertRaises(RuntimeError) as raised,
        ):
            self.worker.action_alerts(
                ['rejected', 'partial', 'last'], 'ack', 'operator text', None, 'operator', ['west'],
            )

        self.assertIn('2 of 3', str(raised.exception))
        self.assertNotIn('private', str(raised.exception))
        rejected.from_action.assert_not_called()
        partial.from_action.assert_called_once_with('ack', 'operator text', None)
        last.from_action.assert_called_once_with('ack', 'operator text', None)
