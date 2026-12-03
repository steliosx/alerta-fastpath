"""Verify both optional public routes on one installed wheel and a private PostgreSQL instance."""
import argparse
from collections import Counter
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from hashlib import sha256
from http.client import HTTPConnection
from importlib.util import module_from_spec, spec_from_file_location
from itertools import product
import json
from pathlib import Path
import shutil
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlencode

import psycopg2

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT/'bench'))
from pool_matrix import daemon, db_url, matrix, wait_ready

PRODUCT = 'bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c'
FIXTURE = '57f8ef8b1da6a9a11a818c750356c7e4d2f17a77'
ROLES = {'east': ['east'], 'west': ['west'], 'empty': ['empty'], 'all': []}
CUTOFF = '2027-01-01T00:00:00.000000Z'


def git(*args):
    return subprocess.check_output(['git', '-C', str(ROOT), *args], text=True).strip()


def digest(document):
    return sha256(json.dumps(document, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def require(value, reason):
    if not value:
        raise RuntimeError(str(reason))


def read_fixture(rig):
    source = rig/'receipt-fixture/bench/full_receipt_detail/run.py'
    expected = subprocess.check_output(['git', '-C', str(ROOT), 'show', FIXTURE+':bench/full_receipt_detail/run.py'])
    require(source.read_bytes() == expected, 'unexpected receipt fixture')
    spec = spec_from_file_location('pinned_receipt_fixture', source)
    result = module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


@contextmanager
def worker(fx, lab, env, uri, options, site, nonce):
    identity = lab/(str(nonce)+'.loaded.json')
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        sock.listen(20)
        port = sock.getsockname()[1]
        app_env = dict(env, DATABASE_URL=uri, PILOT_PAGE=str(int(options[0])), PILOT_RECEIPT=str(int(options[1])),
                       PILOT_SITE=site, PILOT_LOADED=str(identity), GUNICORN_CMD_ARGS='--no-control-socket')
        args = [Path(sys.executable).parent/'gunicorn', '--workers', '1', '--threads', '2',
                '--bind', f'fd://{sock.fileno()}', 'worker:create_app()']
        with daemon(args, app_env, lab, lab/'worker.log', (sock.fileno(),)) as process:
            wait_ready(process, lambda: fx.req(port, None, 'GET', '/alert/'+fx.uid('missing'))[0] == 401)
            yield port, json.loads(identity.read_text())


def statements(cursor):
    cursor.execute('''SELECT query,calls FROM pg_stat_statements
        WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())''')
    result = Counter()
    for query, calls in cursor:
        text = ' '.join(query.split())
        if text.startswith('WITH first_page_counts AS'):
            tag = 'combined_paired' if 'SUM(n)' in text else 'combined'
        elif text.startswith('SELECT severity, status, GROUPING'):
            tag = 'counts_paired' if 'SUM(n)' in text else 'counts'
        elif text.startswith('WITH detail_capability AS'):
            tag = 'receipt'
        elif text.startswith('SELECT * FROM alerts WHERE (id ~*'):
            tag = 'regex'
        elif text.startswith('SELECT * FROM alerts WHERE id='):
            tag = 'primary'
        elif text.startswith(('SELECT id, resource, event, environment', 'SELECT * FROM alerts')) and 'ORDER BY' in text and 'LIMIT' in text:
            tag = 'page'
        else:
            continue
        result[tag] += calls
    return dict(result)


def verify_pages(fx, port, keys, cursor, options, site, digests):
    cases = {
        'ordered': ({'sort-by': 'lastReceiveTime'}, True),
        'with-history': ({'sort-by': 'lastReceiveTime', 'show-history': 'yes'}, True),
        'with-raw': ({'sort-by': 'lastReceiveTime', 'show-raw-data': 'yes'}, True),
        'all-fields': ({'sort-by': 'lastReceiveTime', 'show-history': 'yes', 'show-raw-data': 'yes'}, False),
        'empty': ({'sort-by': 'lastReceiveTime', 'resource': 'missing-pilot-resource'}, True),
        'second-page': ({'sort-by': 'lastReceiveTime', 'page': 2}, False),
    }
    result = {}
    site_override = site in ('both', 'page')
    for role, allowed in ROLES.items():
        for name, (params, eligible) in cases.items():
            params = dict(params, **{'page-size': 7, 'to-date': CUTOFF})
            cursor.execute('''SELECT id,customer,resource,status,severity,text,raw_data,cardinality(history) FROM alerts
                WHERE (cardinality(%s::text[]) = 0 OR customer=ANY(%s::text[]))
                  AND last_receive_time<=%s::timestamp
                  AND (%s::text IS NULL OR resource=%s::text)
                ORDER BY last_receive_time DESC''',
                (allowed, allowed, CUTOFF, params.get('resource'), params.get('resource')))
            all_rows = cursor.fetchall()
            offset = (params.get('page', 1)-1)*7
            page = all_rows[offset:offset+7]
            cursor.execute('SELECT pg_stat_statements_reset()')
            start = datetime.now(timezone.utc)
            code, doc, _ = fx.req(port, keys[role], 'GET', '/alerts?'+urlencode(params))
            end = datetime.now(timezone.utc)
            observed = statements(cursor)
            suffix = '_paired' if site == 'paired-counts' else ''
            want = {'combined'+suffix: 1} if options[0] and eligible and not site_override else {'counts'+suffix: 1, 'page': 1}
            tag = role+'/'+name
            require(observed == want, ('page SQL', options, site, tag, observed, want))
            require(code == 200 and doc['status'] == 'ok' and doc['total'] == (len(all_rows) if page else 0), tag)
            require(doc['severityCounts'] == dict(Counter(row[4] for row in all_rows)), ('severity', tag))
            require(doc['statusCounts'] == dict(Counter(row[3] for row in all_rows)), ('status', tag))
            require([a['id'] for a in doc['alerts']] == [r[0] for r in page], ('ids', tag))
            for item, row in zip(doc['alerts'], page):
                require(item['customer'] == row[1] and item['resource'] == row[2], ('identity', tag))
                require(item['text'] == ('site-page-redaction' if site_override else row[5]), ('site alert page', tag))
                require(item['rawData'] == (row[6] if 'show-raw-data' in params else None), ('raw body', tag))
                require(len(item['history']) == (row[7] or 0 if 'show-history' in params else 0), ('history', tag))
            if not page:
                value = datetime.fromisoformat(doc['lastTime'].replace('Z', '+00:00'))
                # The shipped JSON serializer has millisecond precision.
                require(start.timestamp()-.002 <= value.timestamp() <= end.timestamp()+.002, ('empty lastTime', tag))
                doc['lastTime'] = '<validated within this request>'
            value = digest(doc)
            cache_key = ('site/' if site_override else 'normal/')+tag
            require(digests.setdefault(cache_key, value) == value, ('whole list', cache_key))
            result[tag] = observed
    return result


def verify_details(fx, port, keys, cursor, options, site, layout, cases, digests):
    result = {}
    site_override = site in ('both', 'detail')
    for name, (role, identifier, winners) in cases.items():
        cursor.execute('SELECT pg_stat_statements_reset()')
        trace = fx.uid('pilot-replayed-request-'+name)
        with closing(HTTPConnection('127.0.0.1', port, timeout=10)) as http:
            http.request('GET', '/alert/'+identifier, headers={'Authorization': keys[role], 'X-Request-ID': trace})
            response = http.getresponse()
            raw = response.read(1024*1024+1)
            require(len(raw) <= 1024*1024 and response.getheader('X-Request-ID') == trace, ('detail transport', name))
            code, doc = response.status, json.loads(raw)
        observed = statements(cursor)
        primary = identifier.lower() == identifier and len(identifier) == 36 and name not in ('custom-prefix', 'short-legacy-regex')
        direct = name in ('hot-primary', 'primary-precedence', 'live-parent')
        candidate = options[1] and not site_override and name not in ('custom-prefix', 'short-legacy-regex', 'short-uuid') and not direct
        expected = Counter()
        if primary:
            expected['primary'] += 1
        if candidate:
            expected['receipt'] = 1
        if not direct and (not candidate or layout == 'absent' or len(winners) > 1):
            expected['regex'] = 1
        require(observed == dict(expected), ('detail SQL', options, site, layout, name, observed, expected))
        if winners:
            record = doc.get('alert', {})
            require(code == 200 and record.get('id') in winners and doc.get('total') == 1 and
                    (role == 'all' or record['customer'] == role), ('scoped detail', name))
            require(all(k in record for k in ('rawData', 'history', 'lastReceiveId', 'attributes')), ('full', name))
            require((record['text'] == 'site-detail-redaction') == site_override, ('site detail', name))
            if name == 'primary-precedence':
                require(record['id'] == identifier, 'primary priority')
        else:
            require(code == 404 and 'alert' not in doc and doc['requestId'] == trace, ('missing', name, code))
        # Legacy ambiguous winners can change with the physical plan/index layout.
        cache_key = ('site/' if site_override else 'normal/') + name + ('/'+layout if len(winners) > 1 else '')
        value = digest(doc)
        require(digests.setdefault(cache_key, value) == value, ('whole detail', cache_key, doc.get('alert', {}).get('id')))
        result[name] = observed
    return result


def setup_seed(fx, args, lab, env, cmd, sql):
    shutil.copy(HERE/'worker.py', lab/'worker.py')
    with (lab/'conf.py').open('a') as config:
        config.write(f"\nCUSTOMER_VIEWS=True\nOAUTH2_CLIENT_ID={fx.AUD!r}\nBASE_URL='https://desk.invalid'\n"
                     "FASTPATH_POOL_SIZE=4\n"
                     "if os.environ.get('PILOT_SITE')=='paired-counts': FASTPATH_PAIRED_COUNTS=True\n"
                     "if os.environ.get('PILOT_PAGE')=='1': FASTPATH_CONSISTENT_FIRST_PAGE=True\n"
                     "if os.environ.get('PILOT_RECEIPT')=='1': FASTPATH_RECEIPT_ID_DETAIL=True\n")
    sql('seed', "ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl', '-D', lab/'pg', '-l', lab/'postgres.log', '-w', 'restart')
    sql('seed', """CREATE EXTENSION pg_stat_statements;
        DROP INDEX alerts_id_pattern;
        UPDATE alerts SET customer=CASE WHEN substring(resource FROM 6)::int%5=0 THEN 'west' ELSE 'east' END;""")
    uri = db_url('seed', lab)
    with closing(psycopg2.connect(uri, user=env['PGUSER'], password=env['PGPASSWORD'])) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cases = fx.fixtures(cur)
            cur.execute("""WITH ordered AS (SELECT id,row_number() OVER (ORDER BY id) AS n FROM alerts)
                  UPDATE alerts a SET last_receive_time=timestamp '2025-12-01'+n*interval '1 second',
                    raw_data='raw:'||a.resource,
                    history=ARRAY[ROW(a.id,a.event,a.severity,a.status,a.value,'fixture history','severity',
                          a.create_time,'operator',60)::history]
                  FROM ordered WHERE ordered.id=a.id""")
            require(cur.rowcount == args.rows+15, 'seed row count')
    keys = {role:fx.auth(env, role) for role in ROLES}
    with worker(fx, lab, env, uri, (False, False), 'stock', 'seed') as (port, _):
        receipts = [fx.uid('pilot-live-'+str(i)) for i in range(3)]
        for n, alias in enumerate(receipts):
            code, body, _ = fx.req(port, keys['east'], 'POST', '/alert', {
                'id': alias, 'resource': 'pilot-live', 'environment': 'Development', 'event': 'Test',
                'service': ['Desk'], 'severity': 'major', 'text': 'pilot receipt', 'origin':'fixture'})
            alert = body.get('alert', {})
            require(code == 201 and alert.get('id') == receipts[0] and alert['duplicateCount'] == n and
                    alert['customer'] == 'east' and alert['lastReceiveId'] == alias, 'live intake')
            require(fx.req(port, keys['east'], 'GET', '/alert/'+alias)[0] == 200, 'live receipt before supersession')
    cases.update({'live-parent': ('east', receipts[0], [receipts[0]]),
                  'live-current': ('east', receipts[2], [receipts[0]]),
                  'live-stale': ('east', receipts[1], []),
                  'live-foreign': ('west', receipts[2], []),
                  'short-uuid': ('east', receipts[0][:11], [receipts[0]])})
    sql('seed', 'VACUUM ANALYZE alerts')
    return cases, keys


def qualify(args, lab, env, admin, cmd, sql, unused, driver):
    fx = read_fixture(args.rig)
    wheel, = (args.rig/'download').glob('*.whl')
    wheel_hash = sha256(wheel.read_bytes()).hexdigest()
    cases, keys = setup_seed(fx, args, lab, env, cmd, sql)
    detail_bodies, list_bodies, results, schemas = {}, {}, [], {}
    for layout in ('absent', 'present'):
        dbname = 'pilot_'+layout
        cmd('createdb', '-T', 'seed', dbname)
        uri = db_url(dbname, lab)
        with closing(psycopg2.connect(uri, user=env['PGUSER'], password=env['PGPASSWORD'])) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                if layout == 'present':
                    for statement in (fx.sql, fx.sql2):
                        cur.execute(statement)
                    cur.execute('ANALYZE alerts')
                cur.execute("""SELECT c.relname,pg_get_indexdef(i.indexrelid),i.indisvalid,i.indisready
                    FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid='alerts'::regclass
                    AND c.relname IN ('fastpath_detail_unusual_id','fastpath_detail_changed_receipt')
                    ORDER BY c.relname""")
                schemas[layout] = cur.fetchall()
                require(len(schemas[layout]) == (2 if layout=='present' else 0), 'index count')
                require(all(x[2] and x[3] for x in schemas[layout]), 'index state')
                profiles=[((a,b),'stock') for a,b in product((False,True), repeat=2)]
                if layout == 'present':
                    profiles.append(((True,True),'paired-counts'))
                    profiles.extend((flags, site) for site in ('page','detail','both') for flags in
                                    ((False,False),(True,True)))
                for flags, site in profiles:
                    with worker(fx, lab, env, uri, flags, site, len(results)) as (port, loaded):
                        require(loaded['flags'] == list(flags) and loaded['wheel_sha256'] == wheel_hash and
                                loaded['pool_slots'] == 4 and loaded['paired_counts'] == (site=='paired-counts'), loaded)
                        for sourcefile, seen in loaded['modules'].items():
                            require(seen == sha256((args.rig/'source'/sourcefile).read_bytes()).hexdigest(), sourcefile)
                        pages = verify_pages(fx, port, keys, cur, flags, site, list_bodies)
                        details = verify_details(fx, port, keys, cur, flags, site, layout, cases, detail_bodies)
                    results.append(dict(layout=layout, site=site, flags=flags, loaded=loaded,
                                        public_list_sql=pages, public_detail_sql=details))
                    print('Qualified', layout, flags, site, file=sys.stderr, flush=True)
                cur.execute("SELECT count(*),count(DISTINCT last_receive_time) FROM alerts")
                require(cur.fetchone() == (args.rows+16, args.rows+16), 'unique oracle order')
                cur.execute("SELECT id,last_receive_id,duplicate_count FROM alerts WHERE resource='pilot-live'")
                require(cur.fetchone() == (cases['live-parent'][1],cases['live-current'][1],2), 'persisted duplicate')
    return dict(product=PRODUCT, application_tree=git('rev-parse', PRODUCT+':alerta'),
                product_tree=git('rev-parse', PRODUCT+'^{tree}'), harness=driver, fixture=FIXTURE,
                platform=sys.platform, python=sys.version.split()[0], postgres=cmd('postgres','--version'),
                wheel={'name':wheel.name, 'sha256':wheel_hash, 'bytes':wheel.stat().st_size},
                installed_profiles=len(results), initial_generic_receipts_accepted=3, synthetic_parents=args.rows+16,
                schemas=schemas, profiles=results, full_page_digests=list_bodies, full_detail_digests=detail_bodies)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    parser.add_argument('--rig', type=Path, required=True)
    args = parser.parse_args()
    args.rows = 1000
    if not __debug__:
        raise RuntimeError('qualification requires ordinary Python assertions')
    with TemporaryDirectory(prefix='fp-v2-') as directory:
        result = matrix(Path(directory), args, experiment=lambda *call: qualify(args, *call))
        print(json.dumps(result, sort_keys=True, separators=(',', ':')))
