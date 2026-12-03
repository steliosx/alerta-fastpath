"""Qualify the actual default-off indexed history feature through two authenticated HTTP APIs."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import sys
import tempfile

from urllib.parse import urlencode

from adaptive_history_http import configure, http, tie_checks
from history_trial import compiled_statements


def prepare(lab, product):
    for arm in http.ARMS:
        http.export_application(lab, lab / arm, product)
    configure(lab)
    app = lab / 'lab_app.py'
    source = app.read_text()
    source = source.replace('app = factory()', """app = factory({'FASTPATH_INDEXED_HISTORY': os.environ['LAB_FLAG'] == 'on'})
    active = bool(app.extensions.get('fastpath.indexed_history'))
    if active != (os.environ['EXPECTED_ACTIVE'] == 'yes'):
        raise RuntimeError('Unexpected indexed history route at worker startup')""")
    app.write_text(source)
    capture = compiled_statements(lab / 'shipped')
    return ({role: capture['cases'][case]['shipped'] for role, case in http.ROLES.items()},
            {role: capture['predicates'][case] for role, case in http.ROLES.items()})


def start(arm, lab, env, key, active=False, flag=True):
    return http.api(arm, lab, dict(env, EXPECTED_ACTIVE='yes' if active else 'no',
                                   LAB_FLAG='on' if flag else 'off'), key)


def run(lab, rows, pairs, product):
    product = http.resolve_commit(product)
    queries, predicates = prepare(lab, product)
    migration = (lab / 'projected/alerta/sql/indexed_history.sql').read_text()
    with http.cluster(lab) as (env, sql, version):
        keys = http.create_keys(lab, env)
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
            ties = tie_checks(ports, keys, sql, predicates)
    return {'product': product, 'benchmark': http.resolve_commit('HEAD'), 'postgres': version,
            'rows': rows, 'pairs': pairs, 'same_product_on_both_arms': True, 'flagged_preinstall_http': status,
            'migration_sha256': hashlib.sha256(migration.encode()).hexdigest(),
            'cases': measured, 'fallbacks': fallback, 'ties': ties}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    parser.add_argument('--product', required=True)
    parser.add_argument('--rows', choices=(1000, 100000), type=int, default=1000)
    parser.add_argument('--pairs', choices=(3, 6, 20), type=int, default=6)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='fp-product-history-') as tmp:
        print(json.dumps(run(Path(tmp), args.rows, args.pairs, args.product)))
