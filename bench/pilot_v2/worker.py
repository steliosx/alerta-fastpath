"""Installed worker entry point with independent module identity and opt-in site adapters."""
from hashlib import sha256
from importlib import import_module
from importlib.metadata import distribution
import json
import os
from pathlib import Path
import sys

from alerta.fastpath import create_app as factory


def create_app():
    app = factory()
    from alerta.app import db
    site = os.environ['PILOT_SITE']
    if site in ('page', 'both'):
        previous_page = db.get_alerts

        def site_page(*args, **kwargs):
            return [row._replace(text='site-page-redaction') for row in previous_page(*args, **kwargs)]

        db.get_alerts = site_page
    if site in ('detail', 'both'):
        previous_detail = db.get_alert

        def site_detail(*args, **kwargs):
            row = previous_detail(*args, **kwargs)
            return row._replace(text='site-detail-redaction') if row else row

        db.get_alert = site_detail

    product = distribution('alerta-fastpath')
    wheel = json.loads(product.read_text('direct_url.json'))['archive_info']['hashes']['sha256']
    files = {}
    for name in ('alerta.views.alerts', 'alerta.models.alert', 'alerta.settings',
                 'alerta.database.backends.postgres.base', 'alerta.database.backends.postgres.receipt_detail'):
        path = Path(import_module(name).__file__).resolve()
        assert path.is_relative_to(Path(sys.prefix).resolve())
        relative = Path(*name.split('.')).with_suffix('.py').as_posix()
        files[relative] = sha256(path.read_bytes()).hexdigest()
    facts = {'wheel_sha256': wheel, 'modules': files, 'site': site, 'flags': [
        app.config['FASTPATH_CONSISTENT_FIRST_PAGE'], app.config['FASTPATH_RECEIPT_ID_DETAIL']],
        'paired_counts': app.config['FASTPATH_PAIRED_COUNTS'], 'pool_slots': app.extensions['alerta.postgres'].pool.size}
    Path(os.environ['PILOT_LOADED']).write_text(json.dumps(facts))
    return app
