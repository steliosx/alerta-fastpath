"""Private single-thread WSGI instrument. The installed app owns auth, actions and serialization."""
from pathlib import Path
import os
import time

import alerta
from alerta.fastpath import create_app


def application():
    if not Path(alerta.__file__).resolve().is_relative_to(Path(os.environ['EXPECTED_VENV']).resolve()):
        raise RuntimeError('Application did not load from the expected installed wheel')
    from flask import g, request
    from types import SimpleNamespace
    from alerta.app import db, alarm_model
    from alerta.database.backends.postgres.base import CANONICAL_UUID
    from alerta.models.alert import Alert
    app = create_app()
    if os.environ.get('LAB_COMPACT') == 'candidate':
        # Bench-only upper bound on this known, stock synthetic fixture. It bypasses
        # model hydration; it is not a compatibility gate for an arbitrary deployment.
        original = Alert.find_by_id
        def projected(ident, customers=None):
            if (request.endpoint == 'api.get_alert' and request.args.get('view') == 'operator-ack'
                    and CANONICAL_UUID.fullmatch(ident)):
                scope = 'customer=ANY(%(customers)s)' if customers else '1=1'
                row = db._fetchone(f'SELECT id, resource, status, update_time FROM alerts WHERE id=%(id)s AND {scope}',
                                   {'id':ident,'customers':customers})
                if row is not None:
                    g.used_compact_sql = True
                    return SimpleNamespace(serialize=dict(id=row.id, resource=row.resource,
                        status=row.status or alarm_model.DEFAULT_STATUS, updateTime=row.update_time))
            return original(ident, customers)
        Alert.find_by_id=staticmethod(projected)
    @app.after_request
    def sql_marker(response):
        if getattr(g, "used_compact_sql", False):
            response.headers["X-Lab-Compact-SQL"] = "1"
        return response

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
