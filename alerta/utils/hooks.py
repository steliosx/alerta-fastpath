from contextvars import ContextVar

import blinker
from flask import Flask, current_app

from alerta.exceptions import ApiError, RejectException, SoftTimeLimitExceeded

hook_signals = blinker.Namespace()

pre_receive_hook = hook_signals.signal('pre-receive')
post_receive_hook = hook_signals.signal('post-receive')
status_change_hook = hook_signals.signal('status-change')
take_action_hook = hook_signals.signal('take-action')
_action_status_sender = ContextVar('action_status_sender', default=None)


def send_action_status(alert, status, text):
    """Preserve the signal contract for site receivers and distinguish ingestion."""
    if not current_app.config.get('FASTPATH_SKIP_UNCHANGED_ACTION_METADATA'):
        return status_change_hook.send(alert, status=status, text=text)
    token = _action_status_sender.set(alert)
    try:
        return status_change_hook.send(alert, status=status, text=text)
    finally:
        _action_status_sender.reset(token)


class HookTrigger:

    def __init__(self, app: Flask = None) -> None:
        self.app = app
        if app is not None:
            self.init_app(app)

    def init_app(self, app: Flask) -> None:
        pre_receive_hook.connect(self.process_pre_receive)
        post_receive_hook.connect(self.process_post_receive)
        status_change_hook.connect(self.process_status_change)
        take_action_hook.connect(self.process_take_action)

    def process_pre_receive(self, alert):
        # not used
        pass

    def process_post_receive(self, alert):
        # not used
        pass

    def process_status_change(self, alert, status, text):
        from alerta.utils.api import action_metadata_snapshot, action_metadata_unchanged, process_status
        previous = action_metadata_snapshot(alert) if _action_status_sender.get() is alert else None
        try:
            alert, status, text = process_status(alert, status, text)
        except SoftTimeLimitExceeded:
            raise
        except RejectException as e:
            raise ApiError(str(e), 400)
        except Exception as e:
            raise ApiError(str(e), 500)

        if not action_metadata_unchanged(alert, previous):
            alert.tag(alert.tags)
            alert.attributes = alert.update_attributes(alert.attributes)

        return alert, status, text

    def process_take_action(self, alert, action, text):
        # not used
        pass
