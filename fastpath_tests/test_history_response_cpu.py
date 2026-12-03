"""Compare the optimized timestamp and URL paths with Alerta's wire format."""
from datetime import datetime, timedelta, timezone
from unittest import TestCase
from unittest.mock import patch
from urllib.parse import urljoin

from flask import Flask

from alerta.utils.format import DateTime
from alerta.utils.response import absolute_url


class HistoryResponseTest(TestCase):
    def test_dates_match_legacy_bytes(self):
        class DeploymentTime(datetime):
            pass

        for cls in (datetime, DeploymentTime):
            for year in (1, 99, 999, 1000, 2026, 9999):
                for micros in (0, 999, 1000, 1001, 999999):
                    for zone in (None, timezone.utc, timezone(timedelta(hours=-5))):
                        value = cls(year, 2, 28, 23, 59, 59, micros, tzinfo=zone)
                        expected = value.replace(microsecond=0).strftime('%Y-%m-%dT%H:%M:%S')
                        self.assertEqual(DateTime.iso8601(value), f'{expected}.{micros // 1000:03}Z')

    def test_request_links_match_urljoin_across_mounts_ids_and_hosts(self):
        app = Flask(__name__)
        request_root = 'https://desk.example.invalid/tenant/'
        with app.test_request_context('/', base_url=request_root):
            for configured in ('', '/', '/api', '/api/', '//other.invalid/team',
                               'https://[::1]:8123/api/v2/', 'https://out.invalid/api?x=y#ref'):
                app.config['BASE_URL'] = configured
                base = configured or request_root
                for suffix in ('abcdef12', 'A_B-2', 'legacy/../id', '%2f', 'x?y#z', 'alarm-Å', '.', '', 'a\nb'):
                    path = '/alert/' + suffix
                    self.assertEqual(absolute_url(path), urljoin(base + '/', path.lstrip('/')))
                self.assertEqual(absolute_url(), base)
        with app.test_request_context('/', base_url='https://second.invalid/sub/'):
            app.config['BASE_URL'] = ''
            self.assertEqual(absolute_url('/alert/abc'), 'https://second.invalid/sub/alert/abc')
        self.assertEqual(absolute_url('/alert/abc'), '/alert/abc')

    def test_only_simple_ids_share_url_resolution(self):
        app = Flask(__name__)
        app.config['BASE_URL'] = 'https://public.invalid/team/'
        with app.test_request_context('/'), patch('alerta.utils.response.urljoin', wraps=urljoin) as join:
            for item in ('a', 'b', 'c', 'legacy/../d', 'e?x=y'):
                absolute_url('/alert/' + item)
            self.assertEqual(join.call_count, 3)
