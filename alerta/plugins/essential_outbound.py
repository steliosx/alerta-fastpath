"""Best-effort alert notifications to administrator-configured customer destinations."""
import logging
import threading
from urllib.parse import urlsplit

import requests
from urllib3.exceptions import HTTPError

from alerta.plugins import PluginBase

LOG = logging.getLogger(__name__)


class _NotificationSession(requests.Session):
    def get_redirect_target(self, response):
        # Requests otherwise prepares a redirect request and consumes the body
        # even when allow_redirects=False. Notifications use the configured URL.
        return None


class NotificationWebhook(PluginBase):
    def __init__(self, targets):
        super().__init__('fastpath_outbound')
        if not isinstance(targets, dict):
            raise ValueError('FASTPATH_OUTBOUND_TARGETS must map customers to targets.')
        self.targets = {}
        for customer, cfg in targets.items():
            if not isinstance(customer, str) or not customer or not isinstance(cfg, dict) or set(cfg) - {'url', 'bearer', 'ca_bundle'}:
                raise ValueError('Invalid outbound target.')
            url = cfg.get('url')
            parsed = urlsplit(url) if isinstance(url, str) else None
            if not parsed or parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
                raise ValueError('Outbound targets require an absolute HTTPS URL without credentials or fragments.')
            token = cfg.get('bearer')
            if token is not None and (not isinstance(token, str) or not token or not token.isascii()
                                      or any(ord(c) < 33 or ord(c) == 127 for c in token)):
                raise ValueError('Invalid outbound bearer token.')
            ca_bundle = cfg.get('ca_bundle', True)
            if ca_bundle is not True and (not isinstance(ca_bundle, str) or not ca_bundle.startswith('/')):
                raise ValueError('An outbound private CA bundle must be an absolute file path.')
            self.targets[customer] = (url, token, ca_bundle)
        self._local = threading.local()

    def pre_receive(self, alert, **kwargs):
        return alert

    @staticmethod
    def snapshot(alert):
        return dict(id=alert.id, lastReceiveId=alert.last_receive_id, customer=alert.customer,
                    resource=alert.resource, event=alert.event, severity=alert.severity,
                    status=alert.status, duplicateCount=alert.duplicate_count)

    def post_receive(self, alert, *, stored_notification, **kwargs):
        body = stored_notification
        customer = body['customer']
        target = self.targets.get(customer)
        if target is None:
            return
        url, token, ca_bundle = target
        if not hasattr(self._local, 'sessions'):
            self._local.sessions = {}
        sessions = self._local.sessions
        if customer not in sessions:
            client = _NotificationSession()
            client.trust_env = False
            sessions[customer] = client
        client = sessions[customer]
        headers = {'Authorization': 'Bearer ' + token} if token else {}
        try:
            with client.post(url, headers=headers, json=body, timeout=(1, 2), stream=True,
                             allow_redirects=False, verify=ca_bundle) as response:
                length = response.headers.get('Content-Length', '')
                if response.status_code == 204 or (200 <= response.status_code < 300 and length == '0'):
                    # Read to the HTTP framing boundary so urllib3 releases the
                    # pooled socket, including when no bytes are expected.
                    response.raw.read(1, decode_content=False)
                if not 200 <= response.status_code < 300:
                    LOG.warning('Outbound webhook returned HTTP %d.', response.status_code)
        except (requests.RequestException, HTTPError, OSError):
            LOG.warning('Outbound webhook delivery failed.')
        finally:
            client.cookies.clear()

    def status_change(self, alert, status, text, **kwargs):
        return
