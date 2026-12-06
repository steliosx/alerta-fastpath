"""Lab plugin: three cases of a plugin during housekeeping. Not part of the product.

bench/housekeeping_trial.py --plugin-case copies this file into the lab folder and adds
the plugin to the application that Gunicorn serves. It acts only for the housekeeping
actions 'expired' and 'timeout', and only for an alert whose origin names one of its
groups of the fixture. For each other call it does nothing and returns None, so the
application does not write tags or attributes for it.

  hk-reject_before   take_action raises RejectException: the alert is not changed.
  hk-reject_after    post_action raises RejectException: the change is already stored.
  hk-stop_unshelve   take_action raises an error that is not a rejection. With
                     PLUGINS_RAISE_ON_ERROR = True the application stops the request.

The texts are fixed. The server puts them in its answer and the trial puts that answer in
its report.
"""

from alerta.exceptions import RejectException
from alerta.plugins import PluginBase

NAME = 'lab_cases'
ACTIONS = ('expired', 'timeout')
REJECT_BEFORE = 'hk-reject_before'
REJECT_AFTER = 'hk-reject_after'
STOP = 'hk-stop_unshelve'
REJECT_BEFORE_TEXT = 'lab plugin: rejected before the change'
REJECT_AFTER_TEXT = 'lab plugin: rejected after the change'
STOP_TEXT = 'lab plugin: error before the change'


class LabCases(PluginBase):

    def __init__(self):
        super().__init__(NAME)

    def pre_receive(self, alert, **kwargs):
        return alert

    def post_receive(self, alert, **kwargs):
        return None

    def status_change(self, alert, status, text, **kwargs):
        return None

    def take_action(self, alert, action, text, **kwargs):
        if action in ACTIONS:
            if alert.origin == REJECT_BEFORE:
                raise RejectException(REJECT_BEFORE_TEXT)
            if alert.origin == STOP:
                raise RuntimeError(STOP_TEXT)
        return None

    def post_action(self, alert, action, text, **kwargs):
        if action in ACTIONS and alert.origin == REJECT_AFTER:
            raise RejectException(REJECT_AFTER_TEXT)
        return None
