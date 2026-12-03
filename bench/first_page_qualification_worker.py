"""Record loaded wheel identities and provide a bounded read barrier for two marked requests."""
from hashlib import sha256
from importlib import import_module
from importlib.metadata import distributions
import json
import os
from pathlib import Path
from time import monotonic, sleep

from flask import has_request_context, request


MODULES = ('alerta.views.alerts','alerta.models.alert','alerta.database.backends.postgres.base','alerta.utils.api')


def instrument(app):
    folder = Path(os.environ['LAB_BARRIERS'])
    package = Path(os.environ['LAB_CHECKOUT']).resolve()
    files={}
    for module in MODULES:
        file=Path(import_module(module).__file__).resolve()
        relative=file.relative_to(package)
        files[relative.as_posix()]=sha256(file.read_bytes()).hexdigest()
    product, = (entry for entry in distributions(path=[str(package)]) if entry.name=='alerta-fastpath')
    direct=json.loads(product.read_text('direct_url.json'))['archive_info']['hashes']['sha256']
    site=import_module('site_deferred_probe')
    assert Path(site.__file__).resolve().is_relative_to(package)
    reg=app.extensions['fastpath_plugins']
    assert isinstance(reg.plugins['deferred_page_probe'],site.DeferredPageProbe)
    cfg={key:app.config[key] for key in ('FASTPATH_CONSISTENT_FIRST_PAGE','FASTPATH_PAIRED_COUNTS')}
    (folder/'loaded.json').write_text(json.dumps({'files':files,'wheel_sha256':direct, 'site_module_sha256':sha256(Path(site.__file__).read_bytes()).hexdigest(), 'options':cfg}))

    from alerta.database.backends.postgres.base import Backend
    old=Backend._fetchall

    def marked(db,sql,bindings,*args,**kw):
        rows=old(db,sql,bindings,*args,**kw)
        marker=request.headers.get('X-Qualification-Step') if has_request_context() else None
        beginning=sql.lstrip()
        if marker in ('transfer','closure') and beginning.startswith(('WITH first_page_counts AS','SELECT severity, status, GROUPING')):
            (folder/(marker+'.read')).touch(exist_ok=False)
            limit=monotonic()+10
            while not (folder/(marker+'.release')).exists():
                if monotonic()>limit:
                    raise TimeoutError('The fixture did not release the marked public read')
                sleep(.01)
        return rows
    Backend._fetchall=marked
