"""Exercise scoped desks and original Alerta clients through the same installed wheel."""
import argparse
from collections import Counter
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlencode

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
import filtered_queue_admission as filtered
import multi_customer_queue as joint
from operator_browser import lab_api
from pool_matrix import command, db_url, matrix


SCOPES = dict(filtered.SCOPES, empty=['absent'], global_admin=[])
PROFILES = (
    ('defaults', False, ()),
    ('options_before_indexes', True, ()),
    ('options_after_status_index', True, ('customer', 'status')),
    ('options_after_both_filtered_indexes', True, ('customer', 'status', 'severity')),
    ('options_disabled_with_indexes', False, ('customer', 'status', 'severity')),
)


def legacy_get(port, bearer, route, params):
    with closing(HTTPConnection('127.0.0.1', port, timeout=15)) as conn:
        conn.request('GET', route + '?' + urlencode(params, doseq=True),
                     headers={'Authorization': bearer})
        reply = conn.getresponse()
        body = reply.read(1024 * 1024 + 1)
        if reply.status != 200 or len(body) > 1024 * 1024:
            raise ValueError(f'{route} returned {reply.status} or exceeded the response bound')
        return json.loads(body)


def check_legacy(port, tokens, cur):
    digest = sha256()
    verified = 0
    for role, customers in SCOPES.items():
        for value in (None, 'open', 'absent'):
            where = ['last_receive_time <= %s::timestamp']
            args = [joint.CUTOFF]
            if customers:
                where.append('customer = ANY(%s)')
                args.append(customers)
            if value:
                where.append('status = %s')
                args.append(value)
            where_sql = ' AND '.join(where)
            cur.execute('SELECT id, customer, severity, status FROM alerts WHERE ' + where_sql +
                        ' ORDER BY last_receive_time DESC, resource ASC', args)
            rows = list(cur)
            severity = Counter(row[2] for row in rows)
            status = Counter(row[3] for row in rows)
            params = {'to-date': joint.CUTOFF, 'page-size': 10, 'sort-by': ['lastReceiveTime', 'resource']}
            if value:
                params['status'] = value
            for route in ('/alerts', '/alerts/count'):
                doc = legacy_get(port, tokens[role], route, params)
                actual = (doc['total'], doc['severityCounts'], doc['statusCounts'])
                if actual != (len(rows), dict(severity), dict(status)):
                    raise ValueError(f'{role} {value} {route}: wrong exact counts')
                if route == '/alerts':
                    ids = [(a['id'], a['customer']) for a in doc['alerts']]
                    if ids != [(r[0], r[1]) for r in rows[:10]] or doc['more'] != (len(rows) > 10):
                        raise ValueError(f'{role} {value}: wrong list, order, or pagination')
                digest.update(json.dumps([role, value, route, actual], sort_keys=True).encode())
                verified += 1
    return {'responses': verified, 'digest': digest.hexdigest()}


def observe_paths(cur):
    cur.execute("""SELECT query, calls FROM pg_stat_statements
                    WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())""")
    sums = Counter()
    for query, calls in cur:
        query = query.lstrip()
        if query.startswith('WITH first_page_counts AS'):
            sums['combined_paired' if 'SUM(n)' in query else 'combined_ordinary'] += calls
        if query.startswith('SELECT severity, status, GROUPING'):
            sums['paired' if 'SUM(n)' in query else 'ordinary'] += calls
        if 'matched."lastReceiveTime", matched.id' in query and 'CROSS JOIN LATERAL' in query:
            sums['joint'] += calls
        if 'duplicate_count AS "duplicateCount"' in query and 'customer=ANY' in query:
            if ' AND customer=$' in ' '.join(query.split()):
                sums['filtered_equality'] += calls
    return dict(sums)


def trial(args, lab, env, admin, cmd, sql, baseline, driver):
    application = args.application or driver
    site, wheel_hash = filtered.install(lab, application)
    sql('seed', "ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl', '-D', lab/'pg', '-l', lab/'pg.log', '-w', 'restart')
    sql('seed', f"""CREATE EXTENSION pg_stat_statements;
        UPDATE alerts SET customer=CASE WHEN n%10<6 THEN 'large' WHEN n%10=6 THEN 'small' ELSE 'other' END,
            status=CASE WHEN n<={args.rows//10} THEN 'ack' WHEN n%7<2 THEN 'open' ELSE 'closed' END,
            severity=CASE WHEN n%103=0 THEN 'critical' ELSE 'normal' END,
            last_receive_time=timestamp '2020-01-01'+(n/32)*interval '1 minute'
        FROM (SELECT id AS fixture_id, substring(resource FROM 6)::integer n FROM alerts) f
        WHERE id=fixture_id; VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as config:
        config.write(f"\nCUSTOMER_VIEWS=True\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\n"
                     f"FASTPATH_INBOUND_PROFILES={filtered.PROFILE!r}\n"
                     "if os.environ.get('DESK_OPTIONS') == 'on':\n"
                     "    FASTPATH_PAIRED_COUNTS=True\n    FASTPATH_MULTI_CUSTOMER_QUEUE=True\n"
                     "    FASTPATH_FILTERED_QUEUE_FIELDS=('status','severity')\n")
        if args.consistent_first_page:
            config.write("    FASTPATH_CONSISTENT_FIRST_PAGE=True\n")
    sender = command([str(Path(sys.executable).parent/'alertad'), 'key', '--force',
                      '--username', 'bench@example.invalid', '--scope', 'write:webhooks',
                      '--scope', 'read:alerts', '--customer', 'east', '--duration', '3600'],
                     dict(env, DATABASE_URL=db_url('seed', lab), PYTHONPATH=str(site)), lab)
    joint.SCOPES.update(filtered.SCOPES, empty=['absent'])
    tokens = {r: 'Bearer '+joint.token(env, r) for r in SCOPES if r != 'global_admin'}
    tokens['global_admin'] = 'Key '+admin
    observations = []
    for name, enabled, indexes in PROFILES:
        cmd('createdb', '-T', 'seed', 'sample')
        try:
            for kind in indexes:
                keys = '(customer,last_receive_time DESC,id DESC)' if kind == 'customer' else filtered.DDL[kind]
                sql('sample', 'CREATE INDEX pilot_'+kind+' ON alerts '+keys)
            uri = db_url('sample', lab)
            with closing(psycopg2.connect(uri, user=env['PGUSER'], password=env['PGPASSWORD'])) as conn:
                conn.autocommit = True
                with conn.cursor() as cur, lab_api(site, lab, dict(env, DESK_OPTIONS='on' if enabled else 'off'), admin, uri) as port:
                    cur.execute('SELECT pg_stat_statements_reset()')
                    before = check_legacy(port, tokens, cur)
                    reads, digest = filtered.reads(port, tokens, cur, 1)
                    expected = joint.oracle(cur, filtered.SCOPES['shared'])
                    code, page, _ = joint.get(port, tokens['shared'], {'as-of': joint.CUTOFF, 'page-size': 20})
                    if code != 200 or [(a['id'], a['customer']) for a in page['alerts']] != expected[:20]:
                        raise ValueError('Wrong joint unfiltered queue')
                    writes = filtered.sender_writes(port, sender, cur, 12)
                    changes = {f: filtered.mutation(port, tokens, cur, f, v)
                               for f, v in (('status', 'open'), ('severity', 'normal'))}
                    after = check_legacy(port, tokens, cur)
                    paths = observe_paths(cur)
                    expected_paths = {'paired' if enabled else 'ordinary'}
                    if enabled and args.consistent_first_page:
                        expected_paths.add('combined_paired')
                        # Every role and filter is exercised once before and once after writes.
                        expected_calls = len(SCOPES) * 3 * 2
                        if paths.get('combined_paired') != expected_calls or paths.get('paired') != expected_calls:
                            raise ValueError(f'{name}: unexpected combined page or count-only calls: {paths}')
                    if enabled and 'customer' in indexes:
                        expected_paths.update(('joint','filtered_equality'))
                    if set(paths) != expected_paths or before['digest'] == after['digest']:
                        raise ValueError(f'{name}: expected {expected_paths}, observed {paths}, or counts stayed stale')
            observations.append(dict(profile=name, options=enabled, indexes=indexes, before=before, after=after,
                                     filtered_reads=sum(map(len, reads.values())), filtered_digest=digest,
                                     sender_receipts=writes['distinct_receipts'], sender_parents=writes['parents'],
                                     changes=changes, executed_statements=paths))
        finally:
            cmd('dropdb', 'sample')
    for key in ('before', 'after', 'filtered_digest'):
        if any(o[key] != observations[0][key] for o in observations):
            raise ValueError(f'Profiles differ on {key}')
    app_tree = subprocess.check_output(['git', '-C', str(filtered.ROOT), 'rev-parse', application+':alerta'], text=True).strip()
    return dict(driver=driver, application=application, consistent_first_page=args.consistent_first_page, application_tree=app_tree, wheel=wheel_hash, postgres=cmd('postgres', '--version'),
                rows=args.rows, profiles=observations)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    parser.add_argument('--application', help='Build the selected exact commit into the serving wheel')
    parser.add_argument('--consistent-first-page', action='store_true',
                        help='Enable the combined first page alongside the existing pilot options')
    parser.add_argument('--rows', type=int, default=10000, choices=(10000, 100000))
    args = parser.parse_args()
    with TemporaryDirectory(prefix='fp-pilot-') as directory:
        print(json.dumps(matrix(Path(directory), args, experiment=lambda *a: trial(args, *a)), separators=(',', ':')))
