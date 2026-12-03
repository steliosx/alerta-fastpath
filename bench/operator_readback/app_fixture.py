"""Private single-thread WSGI instrument. The installed app owns auth, actions and serialization."""
from pathlib import Path
import os
import time

import alerta
from alerta.fastpath import create_app


def application():
    # Timings are sequential. Both workers run on the same permitted logical CPU.
    os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
    if not Path(alerta.__file__).resolve().is_relative_to(Path(os.environ['EXPECTED_VENV']).resolve()):
        raise RuntimeError('Application did not load from the expected installed wheel')
    from alerta.models.alert import Alert
    mode = os.environ.get('LAB_SITE_MODE', 'stock')
    original = Alert.serialize

    def site_serialized(alert):
        detail = original.fget(alert)
        detail['resource'] = 'redacted-' + str(len(detail['history']))
        detail['status'] = 'site-' + detail['history'][0]['status']
        del detail['updateTime']
        return detail

    if mode == 'serializer':
        Alert.serialize = property(site_serialized)
    if mode == 'lookup':
        finder = Alert.find_by_id
        class SiteDetail:
            def __init__(self, alert):
                self.alert = alert

            @property
            def serialize(self):
                return site_serialized(self.alert)

        def from_site(alert_id, customers=None):
            found = finder(alert_id, customers)
            return SiteDetail(found) if found else None
        Alert.find_by_id = staticmethod(from_site)
    app = create_app()
    expected = 'HistoryCaster' if os.environ.get('LAB_CAST_ARM') == 'candidate' else 'CompositeCaster'
    if type(app.extensions['alerta.postgres'].history).__name__ != expected:
        raise ValueError('Installed worker loaded the wrong caster')
    serving = app.wsgi_app

    def timed(environ, start_response):
        started = time.process_time_ns()

        def headers(status, response_headers, exc_info=None):
            elapsed = (time.process_time_ns() - started) / 1_000_000
            response_headers.append(('Server-Timing', f'worker;dur={elapsed:.5f}'))
            return start_response(status, response_headers, exc_info)
        return serving(environ, headers)

    app.wsgi_app = timed
    return app
