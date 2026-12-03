"""Private single-thread WSGI instrument. The installed app owns auth, actions and serialization."""
from pathlib import Path
import os
import time

import alerta
from alerta.fastpath import create_app


def application():
    if not Path(alerta.__file__).resolve().is_relative_to(Path(os.environ['EXPECTED_VENV']).resolve()):
        raise RuntimeError('Application did not load from the expected installed wheel')
    app = create_app()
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
