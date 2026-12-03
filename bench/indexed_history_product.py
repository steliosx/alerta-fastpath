"""Qualify the actual default-off indexed history feature through two authenticated HTTP APIs."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile
from zipfile import ZipFile

from urllib.parse import urlencode

from adaptive_history_http import configure, http, tie_checks
from history_trial import compiled_statements


STOCK_910 = 'ed6795f5515b4aee264535214e05400fa332f0e1'


def prepare(lab, product, compare_stock):
    # Build once without network dependency resolution, then install the same
    # wheel in two import roots. Keep server files and scripts out of the result.
    source, wheels = lab / 'source', lab / 'wheels'
    source.mkdir()
    wheels.mkdir()
    archive = lab / 'product.tar'
    subprocess.run(['git', '-C', http.ROOT, 'archive', '-o', archive, product], check=True)
    with tarfile.open(archive) as bundle:
        bundle.extractall(source, filter='data')
    subprocess.run([sys.executable, '-m', 'pip', 'wheel', '--no-index', '--no-deps',
                    '--no-build-isolation', '--wheel-dir', wheels, str(source)],
                   stdout=sys.stderr, check=True)
    wheel, = wheels.glob('*.whl')
    with ZipFile(wheel) as package:
        for arm in http.ARMS:
            if arm == 'shipped' and compare_stock:
                http.export_application(lab, lab / arm, STOCK_910)
            else:
                package.extractall(lab / arm)
    wheel_digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
    configure(lab)
    app = lab / 'lab_app.py'
    source = app.read_text()
    if compare_stock:
        source = source.replace('from alerta.fastpath import create_app as factory', '''if Path(os.environ['LAB_SOURCE']).name == 'shipped':
    from alerta.app import create_app as factory
else:
    from alerta.fastpath import create_app as factory''')
    source = source.replace('app = factory()', """app = factory({'FASTPATH_INDEXED_HISTORY': os.environ['LAB_FLAG'] == 'on'})
    active = bool(app.extensions.get('fastpath.indexed_history'))
    if active != (os.environ['EXPECTED_ACTIVE'] == 'yes'):
        raise RuntimeError('Unexpected indexed history route at worker startup')""")
    app.write_text(source)
    capture = compiled_statements(lab / 'shipped')
    return (wheel_digest, {role: capture['cases'][case]['shipped'] for role, case in http.ROLES.items()},
            {role: capture['predicates'][case] for role, case in http.ROLES.items()})


def start(arm, lab, env, key, active=False, flag=True):
    return http.api(arm, lab, dict(env, EXPECTED_ACTIVE='yes' if active else 'no',
                                   LAB_FLAG='on' if flag else 'off'), key)


def run(lab, rows, pairs, product, compare_stock):
    product = http.resolve_commit(product)
    wheel_digest, queries, predicates = prepare(lab, product, compare_stock)
    migration = (lab / 'projected/alerta/sql/indexed_history.sql').read_text()
    with http.cluster(lab) as (env, sql, version):
        keys = http.create_keys(lab, env)
        for customer in ('rare', 'empty'):
            create = [str(Path(sys.executable).parent / 'alertad'), 'key', '--force', '--username',
                      'bench@example.invalid', '--scope', 'read:alerts', '--duration', '10800',
                      '--customer', customer]
            key = http.command(create, dict(env, PYTHONPATH=str(lab / 'shipped')), lab)
            if not re.fullmatch(r'[A-Za-z0-9_-]{40}', key) or key in keys.values():
                raise ValueError('Unexpected scoped fixture key')
            keys[customer] = key
        sql(http.unique_fixture(rows))
        url = '/alerts/history?page-size=10'
        with start('projected', lab, env, keys['admin']) as preinstall:
            status, body, _ = http.wire_request(preinstall, url, keys['acme'])
            if status != 200 or json.loads(body)['total'] != 10:
                raise ValueError('Flagged worker could not use the flat query before optional migration')
        # psql reads from standard input, executing each concurrent index build outside a transaction.
        sql(migration)
        sql('VACUUM ANALYZE alerts')
        with ExitStack() as stack:
            ports = {'shipped': stack.enter_context(start('shipped', lab, env, keys['admin'], flag=False)),
                     'projected': stack.enter_context(start('projected', lab, env, keys['admin'], active=True))}
            measured = http.measure(ports, keys, sql, queries, pairs, drops_array=False)
            resource = sql("SELECT resource FROM alerts WHERE customer='acme' AND cardinality(history)>0 ORDER BY id LIMIT 1")
            fallback = {}
            for label, path in [('selective', '/alerts/history?' + urlencode({'resource': resource, 'page-size': 10})),
                                ('deep', '/alerts/history?page-size=1000&page=2')]:
                bodies = [http.wire_request(ports[arm], path, keys['acme'])[:2] for arm in http.ARMS]
                if bodies[0] != bodies[1] or bodies[0][0] != 200:
                    raise ValueError('Fallback differs for ' + label)
                fallback[label] = {'rows': json.loads(bodies[0][1])['total'],
                                   'sha256': hashlib.sha256(bodies[0][1]).hexdigest()}
                if fallback[label]['rows'] == 0:
                    raise ValueError('Fallback case has no eligible rows: ' + label)
            scoped = {}
            for role in ('rare', 'empty'):
                replies = [http.wire_request(ports[arm], url, keys[role])[:2] for arm in http.ARMS]
                if replies[0] != replies[1] or replies[0][0] != 200:
                    raise ValueError('Unexpected scoped response: ' + role)
                rows_seen = json.loads(replies[0][1])['history']
                if len(rows_seen) != (0 if role == 'empty' else 10) or any(row['customer'] != role for row in rows_seen):
                    raise ValueError('Unexpected tenant membership: ' + role)
                scoped[role] = len(rows_seen)
            ties = tie_checks(ports, keys, sql, predicates)
        # Trace a few untimed requests in new workers. Publish the observed
        # query shapes only; the private PostgreSQL logs also contain fixture keys.
        sql("ALTER DATABASE sample SET log_statement = 'all'")
        shapes = {}
        with ExitStack() as stack:
            ports = {'shipped': stack.enter_context(start('shipped', lab, env, keys['admin'], flag=False)),
                     'projected': stack.enter_context(start('projected', lab, env, keys['admin'], active=True))}
            cases = [('shipped', 'acme', url, 'flat'), ('projected', 'acme', url, 'indexed'),
                     ('projected', 'admin', url, 'indexed'), ('projected', 'acme', '/alerts/history?resource=node-7', 'flat'),
                     ('projected', 'acme', '/alerts/history?page=2&page-size=1000', 'flat')]
            for arm, role, path, expected in cases:
                with (lab / 'pg.log').open('rb') as log:
                    log.seek(0, 2)
                    response = http.wire_request(ports[arm], path, keys[role])
                    observed = log.read()
                indexed = b'WITH seed AS MATERIALIZED' in observed
                flat = b'FROM alerts, unnest(history[1:100])' in observed
                if response[0] != 200 or (indexed, flat) != (expected == 'indexed', expected == 'flat'):
                    raise ValueError(f'Unexpected PostgreSQL statement during {arm} {role} {path}')
                shapes[f'{arm}/{role}/{path}'] = expected

    return {'product': product, 'benchmark': http.resolve_commit('HEAD'), 'postgres': version,
            'rows': rows, 'pairs': pairs, 'wheel_sha256': wheel_digest, 'control_source': STOCK_910 if compare_stock else product,
            'same_product_on_both_arms': not compare_stock, 'flagged_preinstall_http': status,
            'migration_sha256': hashlib.sha256(migration.encode()).hexdigest(),
            'cases': measured, 'fallbacks': fallback, 'scoped_rows': scoped, 'observed_statements': shapes, 'ties': ties}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    parser.add_argument('--product', required=True)
    parser.add_argument('--stock', action='store_true', help='Run unchanged upstream Alerta 9.1.0 for the flat arm')
    parser.add_argument('--rows', choices=(1000, 100000), type=int, default=1000)
    parser.add_argument('--pairs', choices=(3, 6, 20), type=int, default=6)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='fp-product-history-') as tmp:
        print(json.dumps(run(Path(tmp), args.rows, args.pairs, args.product, args.stock)))
