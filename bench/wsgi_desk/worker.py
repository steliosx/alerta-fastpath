"""Record installation and process-local settings after the WSGI worker loads this app."""
from importlib.metadata import distribution
import json
import os
from pathlib import Path
import sys
import alerta
import psycopg2
from alerta.fastpath import create_app as make_app


def create_app():
    app=make_app()
    assert Path(alerta.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
    sha=json.loads(distribution('alerta-fastpath').read_text('direct_url.json'))['archive_info']['hashes']['sha256']
    with psycopg2.connect(os.environ['DATABASE_URL']) as conn,conn.cursor() as cur:
        cur.execute("SELECT current_setting('max_parallel_workers_per_gather'),current_setting('statement_timeout')")
        parallel,timeout=cur.fetchone()
    target=Path(os.environ['LAB_MANIFEST'])/f'{os.getpid()}.json'
    temporary=target.with_suffix('.tmp')
    temporary.write_text(json.dumps(dict(pid=os.getpid(),wheel=sha,pool=app.extensions['alerta.postgres'].pool.size,
        flags=[app.config['FASTPATH_CONSISTENT_FIRST_PAGE'],app.config['FASTPATH_PAIRED_COUNTS']],parallel=int(parallel),timeout=timeout)))
    temporary.replace(target)
    return app
