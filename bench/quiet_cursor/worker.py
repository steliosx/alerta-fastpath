"""Unmodified timed WSGI factory; opt-in counters and a custom JSON contract for a separate untimed worker."""
import os
from pathlib import Path

from alerta import __file__ as installed
from alerta.fastpath import create_app


def application():
    if not Path(installed).resolve().is_relative_to(Path(os.environ['QUALIFIED_VENV'])):
        raise RuntimeError('WSGI imported outside the installed environment')
    app = create_app()
    if os.environ['TRACE_WORKER'] == '0':
        return app

    from flask import g
    from alerta.database.backends.postgres.base import Backend
    from alerta.views import queue
    read = Backend.get_operator_queue
    def counted_read(self, *args, **kwargs):
        g.reads = getattr(g, 'reads', 0) + 1
        return read(self, *args, **kwargs)
    Backend.get_operator_queue = counted_read

    class CountCursor(queue.URLSafeTimedSerializer):
        def dumps(self, *args, **kwargs):
            g.issued = getattr(g, 'issued', 0) + 1
            return super().dumps(*args, **kwargs)
    queue.URLSafeTimedSerializer = CountCursor

    # A site JSON provider can influence a projection fingerprint. This contract
    # changes the exact serialized hash input, while leaving the response array
    # representation compatible with the public API.
    class DeskJson(type(app.json)):
        def dumps(self, obj, **kwargs):
            if isinstance(obj, dict) and 'id' in obj and 'lastReceiveTime' in obj:
                g.hashes = getattr(g, 'hashes', 0) + 1
                obj = dict(obj, siteVersion='v1')
            return super().dumps(obj, **kwargs)
    app.json = DeskJson(app)
    @app.after_request
    def trace(response):
        response.headers['X-Lab-Trace'] = ','.join(str(getattr(g, name, 0)) for name in ('reads', 'issued', 'hashes'))
        return response
    return app
