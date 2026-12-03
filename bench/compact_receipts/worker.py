"""Test-only Gunicorn factory for installed Fastpath and a site write-audit receiver."""

import json
import os
from pathlib import Path

from flask import Response

from alerta.fastpath import create_app
from alerta.utils.audit import write_audit_trail


def record(_, *, event, user, customers, resource_id, **kwargs):
    with open(os.environ['RECEIPT_AUDIT'], 'a', encoding='utf-8') as trace:
        print(json.dumps([event, user, customers, resource_id]), file=trace)


def application():
    import alerta
    if not Path(alerta.__file__).resolve().is_relative_to(Path(os.environ['RECEIPT_VENV']).resolve()):
        raise RuntimeError('Application did not load from installed wheel')
    app = create_app()
    write_audit_trail.connect(record, sender=app, weak=False)

    @app.get('/_qualification_calibrate/<int:size>')
    def calibrate(size):
        if size not in (1, 262144):
            return Response(status=404)
        return Response(b'x' * size, content_type='application/octet-stream')

    return app
