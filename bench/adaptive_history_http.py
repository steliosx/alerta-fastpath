"""Compare the exact combined Fastpath build with a disposable adaptive history-query variant."""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
import tempfile

if __package__:
    from . import adaptive_history_trial as adaptive
    from . import history_projection_http as http
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import adaptive_history_trial as adaptive
    import history_projection_http as http


PRODUCT = '5e6c99290b54c6cfe1d78c49a392026fd789bf09'
BENCH = Path(__file__).resolve().parent
FLAT_SELECT = '''        select = """
            SELECT resource, environment, service, "group", tags, attributes, origin, customer, h.*
              FROM alerts, unnest(history[1:{limit}]) h
             WHERE {where}
          ORDER BY update_time DESC
        """.format(where=query.where, limit=current_app.config['HISTORY_LIMIT'])'''
PAGING = 'self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)'
ADAPTIVE_SELECT = '''        from adaptive_history_trial import LIMIT, candidate
        if current_app.config['HISTORY_LIMIT'] != LIMIT:
            raise RuntimeError('Unexpected history limit for the adaptive index')
        select = candidate(query.where, page_size, page, True)'''
ROLE_CASE = {'admin': 'admin_all', 'acme': 'tenant_acme'}
KEY = ('resource', 'value', 'id')
TIE_PAGE = 3
TIE_POOL = 32


def substitute(text):
    start = text.index('    def get_history(self, query=None, page=None, page_size=None):')
    end = text.index('\n    def ', start + 5)
    method = text[start:end]
    if method.count(FLAT_SELECT) != 1 or method.count(PAGING) != 1:
        raise ValueError('The exact get_history SQL or pagination differs from the reviewed source')
    method = method.replace(FLAT_SELECT, ADAPTIVE_SELECT).replace(PAGING, 'self._fetchall(select, query.vars)')
    return text[:start] + method + text[end:]


def prepare(lab):
    product = http.resolve_commit(PRODUCT)
    if product != PRODUCT:
        raise ValueError('Expected the exact combined Fastpath commit')
    flat, indexed = lab / 'shipped', lab / 'projected'
    http.export_application(lab, flat, product)
    shutil.copytree(flat, indexed, symlinks=True)
    backend = indexed / http.BACKEND
    backend.write_text(substitute(backend.read_text()))
    captures = {arm: adaptive.prior.compiled_statements(lab / arm) for arm in http.ARMS}
    if captures['shipped']['predicates'] != captures['projected']['predicates']:
        raise ValueError('The application filters differ across arms')
    flat_sql = {}
    predicates = {}
    for role, case in ROLE_CASE.items():
        where = captures['shipped']['predicates'][case]
        flat_sql[role] = captures['shipped']['cases'][case]['shipped']
        if captures['projected']['cases'][case]['shipped'] != adaptive.candidate(where, 10, 1, True):
            raise ValueError('Unexpected emitted adaptive SQL')
        predicates[role] = where
    return flat_sql, predicates


def configure(lab):
    (lab / 'conf.py').write_text(
        f'BASE_URL = {http.URL_BASE!r}\nAUTH_REQUIRED = True\nALLOW_READONLY = False\n'
        "SIGNUP_ENABLED = False\nDEBUG = False\nADMIN_USERS = ['bench@example.invalid']\n")
    (lab / 'lab_app.py').write_text(
        'import os, sys\nfrom pathlib import Path\nimport alerta\nfrom alerta.fastpath import create_app as factory\n'
        f'sys.path.append({str(BENCH)!r})\n'
        'def create_app():\n'
        "    if Path(alerta.__file__).resolve().parent != Path(os.environ['LAB_SOURCE']) / 'alerta':\n"
        "        raise RuntimeError('Wrong Fastpath package')\n"
        '    app = factory()\n'
        "    if app.config['DATABASE_URL'] != os.environ['DATABASE_URL'] or app.config['HISTORY_LIMIT'] != 100:\n"
        "        raise RuntimeError('Unexpected Fastpath backend settings')\n"
        '    return app\n')


def tie_fixture():
    # Two acme parents and two foreign parents, all with repeated entry IDs.
    # A separate existing NULL timestamp can sort ahead of these finite ties.
    ids = ', '.join(adaptive.prior.alert_id(i) for i in (1, 8, 7, 14))
    return f"""UPDATE alerts SET history = ARRAY(
        SELECT ROW('tie-shared', event, 'major', 'open', j::text, 'tie', 'status',
                   timestamp '2100-01-01', 'fixture', 60)::history FROM generate_series(1,4) j ORDER BY j
        ) WHERE id IN ({ids})"""


def row_key(row):
    return tuple(row[name] for name in KEY)


def tie_page(arm, expected, pool, document, role, offset, size):
    rows = document['history']
    keys = [row_key(r) for r in rows]
    wanted = expected[offset:offset + size]
    source = {tuple(r[:3]): r[3] for r in expected}
    if (document['status'] != 'ok' or document['total'] != len(wanted) or len(rows) != len(wanted)
            or len(set(keys)) != len(keys) or any(k not in source or k not in pool or pool[k] != r for k, r in zip(keys, rows))
            or [source.get(k) for k in keys] != [r[3] for r in wanted]):
        raise ValueError('Invalid fields, membership or timestamp order on a tied HTTP page')
    if role == 'acme' and any(r['customer'] != 'acme' for r in rows):
        raise ValueError('Foreign tenant on a tied HTTP page')
    if arm == 'projected' and keys != [tuple(r[:3]) for r in wanted]:
        raise ValueError('Adaptive HTTP page disagrees with the parent/ordinal tie rule')
    return keys


def tie_checks(ports, keys, sql, predicates):
    sql(tie_fixture())
    results = {}
    for role, where in predicates.items():
        ordered = adaptive.prior.ORDERED.format(where=where)
        # Read the whole small boundary-tie group, then independently check
        # timestamp order and membership for each side of the page boundary.
        refs = sql(f'SELECT json_build_array(resource,value,id,update_time) FROM ({ordered} LIMIT {TIE_POOL}) q')
        expected = [json.loads(line) for line in refs.splitlines()]
        expected_keys = [tuple(r[:3]) for r in expected]
        expected_ties = 8 if role == 'acme' else 16
        if len(set(expected_keys)) != TIE_POOL or sum(k[2] == 'tie-shared' for k in expected_keys) != expected_ties:
            raise ValueError('Ambiguous or incomplete tie-control fixture')
        url = f'/alerts/history?page-size={TIE_POOL}'
        status, body, _ = http.wire_request(ports['shipped'], url, keys[role])
        if status != 200:
            raise ValueError('Tied flat control failed')
        rows = json.loads(body)['history']
        pool = {row_key(r): r for r in rows}
        if set(pool) != set(expected_keys) or len(rows) != TIE_POOL:
            raise ValueError('Tied flat control did not contain the complete reference group')
        for page in (1, 2):
            url = f'/alerts/history?page-size={TIE_PAGE}&page={page}'
            observed = []
            for arm in http.ARMS:
                status, body, _ = http.wire_request(ports[arm], url, keys[role])
                if status != 200:
                    raise ValueError(f'Tied page failed for {arm}, {role}, {page}')
                observed.append(tie_page(arm, expected, pool, json.loads(body), role, (page-1)*TIE_PAGE, TIE_PAGE))
            results[f'{role}/page{page}'] = {'rows': len(observed[0]), 'same_tie_order_observed': observed[0] == observed[1],
                                             'adaptive_matches_total_order': True, 'flat_matches_legal_order': True}
    return results


def run(lab, rows, pairs):
    flat_sql, predicates = prepare(lab)
    configure(lab)
    with http.cluster(lab) as (env, sql, version):
        keys = http.create_keys(lab, env)
        sql(http.unique_fixture(rows))
        sql(adaptive.PEAK_SCHEMA)
        sql('VACUUM ANALYZE alerts')
        # Same immutable alert rows, credentials and physical database for both APIs.
        # Each uses the production factory and all stock authorization and serialization.
        plans = {}
        for role, size in http.CASES:
            queries = {'flat': flat_sql[role] + f' LIMIT {size} OFFSET 0',
                       'adaptive': adaptive.candidate(predicates[role], size, 1, True)}
            plans[f'{role}/{size}'] = {arm: json.loads(sql('EXPLAIN (FORMAT JSON) ' + query))[0]
                                       for arm, query in queries.items()}
        with ExitStack() as stack:
            ports = {arm: stack.enter_context(http.api(arm, lab, env, keys['admin'])) for arm in http.ARMS}
            measured = http.measure(ports, keys, sql, flat_sql, pairs, drops_array=False)
            ties = tie_checks(ports, keys, sql, predicates)
    results = {case: {'flat': v['shipped'], 'adaptive': v['projected'], 'verified_rows': v['verified_rows'],
                      'http_body_bytes': v['http_body_bytes'], 'body_sha256': v['body_sha256']}
               for case, v in measured.items()}
    return {'schema': 1, 'product': PRODUCT, 'benchmark': http.resolve_commit('HEAD'), 'postgres': version,
            'python': sys.version.split()[0], 'rows': rows, 'pairs': pairs, 'factory': 'alerta.fastpath.create_app',
            'application_difference': 'One disposable copy replaces only the SQL and its pagination in Backend.get_history.',
            'measurement': 'One synchronous Gunicorn worker per arm, direct PostgreSQL; one identity-encoded loopback'
                ' HTTP request at a time. End at the last body byte, before JSON decoding. Fixed BASE_URL,'
                ' deterministic synthetic IDs from the common fixture, unique finite dates and one NULL date.'
                ' Rotating cases and alternating arm order. Anonymous denial, byte-identical complete response,'
                ' seeded ordering and tenant authorization checked before timing; each sample SHA-256 checked.'
                ' Untimed equal-date fixture follows measurement. Per-commit WAL is measured separately.',
            'results': results, 'tie_checks': ties, 'plans': plans,
            'adaptive_sql_sha256': sha256((BENCH / 'adaptive_history_trial.py').read_bytes()).hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    parser.add_argument('--rows', type=int, choices=(1000, 100000), default=1000)
    parser.add_argument('--pairs', type=int, choices=(3, 6, 20, 100), default=6)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='fp-adaptive-http-') as d:
        print(json.dumps(run(Path(d), args.rows, args.pairs), indent=2))


if __name__ == '__main__':
    main()
