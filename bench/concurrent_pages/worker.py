import json
import os
from importlib.metadata import distribution
from pathlib import Path
import sys

import alerta
import psycopg2
from alerta.fastpath import create_app as factory


def create_app():
    app = factory()
    assert Path(alerta.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
    assert app.extensions['alerta.postgres'].pool.size == 4
    product=distribution('alerta-fastpath')
    always=json.loads(product.read_text('direct_url.json'))['archive_info']['hashes']['sha256']
    with psycopg2.connect(os.environ['DATABASE_URL']) as conn, conn.cursor() as cur:
        cur.execute("SELECT current_setting('max_parallel_workers_per_gather'),current_setting('statement_timeout')")
        settings=cur.fetchone()
    (Path(os.environ['LAB_MANIFEST'])/str(os.getpid())).write_text(json.dumps(dict(
        wheel=always, parallel=int(settings[0]), statement_timeout=settings[1],
        combined=app.config['FASTPATH_CONSISTENT_FIRST_PAGE'], paired=app.config['FASTPATH_PAIRED_COUNTS'])))
    return app
