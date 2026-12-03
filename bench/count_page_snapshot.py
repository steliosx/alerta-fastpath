"""Compare the public first page under concurrent status changes and emulated database RTT."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from hashlib import sha256
from http.client import HTTPConnection
from itertools import islice
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
from urllib.parse import urlencode

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
from filtered_queue_admission import install
import multi_customer_queue as joint
from operator_browser import lab_api
from pool_matrix import DB_PORT, db_url, matrix, row_id, seed_sql
from site_placement import delayed_pg_socket


SCOPES = {'large': ['large'], 'quiet': ['quiet'], 'missing': ['absent']}
CASES = ('large', 'quiet', 'missing')
SOURCES = {'lateral':'981d79156a5aa6af3fffa62d455322ab1194c180',
           'scalar':'8a3dc6ee93218a8cb7a207516fdb227d637d58c6',
           'narrow':'7da23c695b45836a79113226990a888b2616e0aa'}


def page_fixture(rows):
    return seed_sql(rows,
        resource="CASE WHEN i=1 THEN 'snapshot-canary' ELSE 'node-'||i END",
        customer="CASE WHEN i%100<60 THEN 'large' WHEN i%100=98 THEN 'quiet' ELSE 'other' END",
        last_receive_time="timestamp '2020-01-01' + i*interval '1 second'")


def verify_seed(cur, rows):
    cur.execute("""SELECT attname, format_type(atttypid,atttypmod) FROM pg_attribute
                   WHERE attrelid='alerts'::regclass AND attname=ANY(%s)""",
                (['id','customer','severity','status','last_receive_time'],))
    schema = dict(cur.fetchall())
    expected = dict(id='text', customer='text', severity='text', status='text',
                    last_receive_time='timestamp without time zone')
    if schema != expected:
        raise ValueError(f'Unexpected alert schema: {schema}')
    cur.execute("""SELECT customer,severity,status,count(*) FROM alerts
                   WHERE last_receive_time<=%s::timestamp GROUP BY 1,2,3 ORDER BY 1,2,3""",
                (joint.CUTOFF,))
    distributions = cur.fetchall()
    if distributions != [('large','critical','open',rows//100),
                         ('large','normal','open',59*rows//100),
                         ('other','normal','open',39*rows//100),
                         ('quiet','normal','open',rows//100)]:
        raise ValueError(f'Unexpected initial distributions: {distributions}')
    cur.execute("SELECT count(*), count(*) FILTER (WHERE resource='snapshot-canary' AND customer='large') FROM alerts")
    if cur.fetchone() != (rows,1):
        raise ValueError('Seeded alerts or snapshot sentinel missing')
    top_ids = {}
    for desk, test in [('large', lambda n: n%100<60), ('quiet', lambda n: n%100==98)]:
        cur.execute("""SELECT id FROM alerts WHERE customer=%s AND last_receive_time<=%s::timestamp
                       ORDER BY last_receive_time DESC LIMIT 100""",(desk,joint.CUTOFF))
        actual = [item[0] for item in cur.fetchall()]
        expected_ids = [row_id(i) for i in islice((i for i in range(rows,0,-1) if test(i)), 100)]
        if actual != expected_ids:
            raise ValueError(f'Unexpected first 100 {desk} alert IDs')
        top_ids[desk] = sha256('\n'.join(actual).encode()).hexdigest()
    return dict(schema=schema, distributions=distributions, top_ids_sha256=top_ids)


def public_page(port, token, params, marker=None):
    headers = {'Authorization': 'Bearer '+token}
    if marker:
        headers['X-Disposable-Step'] = marker
    with closing(HTTPConnection('127.0.0.1', port, timeout=20)) as conn:
        started = time.perf_counter()
        conn.request('GET', '/alerts?'+urlencode(params, doseq=True), headers=headers)
        response = conn.getresponse()
        body = response.read(2 * 1024 * 1024 + 1)
        elapsed = (time.perf_counter()-started)*1000
    if response.status != 200 or len(body) > 2 * 1024 * 1024:
        raise ValueError(f'Invalid page response {response.status} of {len(body)} bytes')
    return json.loads(body), round(elapsed, 3)


def pause_after_query(lab):
    # The fixture pauses only two marked local requests after PostgreSQL returned
    # their count or combined-page statement. Independent commits then leave a
    # reproducible gap before the ordinary loader performs its second SELECT.
    entry = lab/'lab_app.py'
    hook = """
    from alerta.database.backends.postgres.base import Backend
    from flask import has_request_context, request
    import time
    original = Backend._fetchall
    def read(db, sql, bindings, *args, **kwargs):
        rows = original(db, sql, bindings, *args, **kwargs)
        marker = request.headers.get('X-Disposable-Step') if has_request_context() else None
        if marker in ('plan-large','plan-quiet','plan-missing'):
            import json
            stmt=sql.lstrip()
            if stmt.startswith('SELECT severity, status, GROUPING'):
                kind='counts'
            elif stmt.startswith(('WITH first_page_counts AS','WITH first_page_candidates AS')):
                kind='combined'
            elif stmt.startswith('SELECT id, resource, event, environment'):
                kind='list'
            else:
                return rows
            explain = 'EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) '+sql
            plan = original(db, explain, bindings, *args, **kwargs)[0][0][0]
            def describe(node):
                keys=('Node Type','Parent Relationship','Subplan Name','Actual Rows','Actual Loops',
                      'Workers Planned','Workers Launched','Shared Hit Blocks','Shared Read Blocks',
                      'Temp Read Blocks','Temp Written Blocks','Sort Method','Index Name','Plan Width')
                return {**{k:node[k] for k in keys if k in node},
                        'children':[describe(n) for n in node.get('Plans',[])]}
            output=Path(os.environ['LAB_PAUSES'])/(marker+'-'+kind+'.json')
            output.write_text(json.dumps({'ms':plan['Execution Time'],'plan':describe(plan['Plan'])}))
        if marker in ('open-to-closed','closed-to-open') and (
                sql.lstrip().startswith('SELECT severity, status, GROUPING') or
                sql.lstrip().startswith(('WITH first_page_counts AS','WITH first_page_candidates AS'))):
            directory=Path(os.environ['LAB_PAUSES'])
            (directory/(marker+'.read')).touch(exist_ok=False)
            deadline=time.monotonic()+8
            while not (directory/(marker+'.release')).exists():
                if time.monotonic()>=deadline: raise RuntimeError('Lost disposal test barrier')
                time.sleep(.01)
        return rows
    Backend._fetchall = read
    from alerta.models.alert import Alert
    mode = os.getenv('LAB_SITE_OVERRIDE')
    if mode == 'model':
        load = Alert.find_all
        def site_load(*args, **kwargs):
            result = load(*args, **kwargs)
            for alert in result:
                alert.tags = list(alert.tags or []) + ['site-list-loader']
            return result
        Alert.find_all = staticmethod(site_load)
    elif mode == 'record':
        convert = Alert.from_record
        def site_convert(cls, row):
            if 'ordinal' in row._fields:
                raise ValueError('Site row converter received additional fields')
            result = convert(row)
            result.tags = list(result.tags or []) + ['site-row-converter']
            return result
        Alert.from_record = classmethod(site_convert)
    elif mode == 'backend':
        from alerta.app import db as registered_database
        concrete = type(registered_database)
        get_alerts = concrete.get_alerts
        def site_get(db, *args, **kwargs):
            records = get_alerts(db, *args, **kwargs)
            return [r._replace(tags=list(r.tags or []) + ['site-backend']) for r in records]
        concrete.get_alerts = site_get
"""
    entry.write_text(entry.read_text().replace('    return app', hook+'    return app'))


def synchronized_changes(port, token, cur, directory, combined):
    params = {'sort-by':'lastReceiveTime', 'page-size':10, 'to-date':joint.CUTOFF,
              'resource':'snapshot-canary', 'status':'open'}
    found = {}
    for tag,initial,changed in [('open-to-closed','open','closed'),('closed-to-open','closed','open')]:
        cur.execute("UPDATE alerts SET status=%s WHERE resource='snapshot-canary'",(initial,))
        with ThreadPoolExecutor(max_workers=1) as worker:
            pending = worker.submit(public_page, port, token, params, tag)
            deadline=time.monotonic()+8
            while not (directory/(tag+'.read')).exists():
                if pending.done():
                    pending.result()
                    raise RuntimeError('Marked read completed without pausing')
                if time.monotonic() > deadline:
                    raise RuntimeError('Timed out waiting for marked PostgreSQL read')
                time.sleep(.01)
            cur.execute("UPDATE alerts SET status=%s WHERE resource='snapshot-canary'",(changed,))
            (directory/(tag+'.release')).touch()
            doc,_=pending.result()
        before=int(initial=='open')
        after=int(changed=='open')
        inspected = [len(doc['alerts']),sum(doc['statusCounts'].values()),doc['total']]
        expected_rows = before if combined else after
        if inspected != [expected_rows,before,before if expected_rows else 0]:
            raise ValueError(f'Unexpected concurrent page for {tag}: {inspected}')
        fresh,_=public_page(port, token, params)
        if (len(fresh['alerts']), fresh['total'],sum(fresh['statusCounts'].values())) != (after,after,after):
            raise ValueError('A fresh HTTP request failed to observe the committed change')
        found[tag] = {'rows':inspected[0],'count_distribution_total':inspected[1],
                      'reported_total':inspected[2],'fresh_page_total':after}
    return found


def summaries(cur):
    cur.execute("""SELECT query,calls FROM pg_stat_statements
                    WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())""")
    keys={'ordinary_counts':0,'combined':0}
    for query,calls in cur:
        if query.lstrip().startswith(('WITH first_page_counts AS','WITH first_page_candidates AS')):
            keys['combined']+=calls
        elif query.lstrip().startswith('SELECT severity, status, GROUPING'):
            keys['ordinary_counts']+=calls
    return keys


def verify_site_loaders(lab, product, env, admin, uri, token, cur):
    profiles = {}
    for mode, tag in [('model','site-list-loader'),('record','site-row-converter'),('backend','site-backend')]:
        with lab_api(product, lab, dict(env, ONE_PAGE='on', LAB_SITE_OVERRIDE=mode), admin, uri) as port:
            cur.execute('SELECT pg_stat_statements_reset()')
            doc, _ = public_page(port, token, {'page-size':10, 'sort-by':'lastReceiveTime', 'to-date':joint.CUTOFF})
            observed = summaries(cur)
            if (len(doc['alerts']) != 10 or any(tag not in row['tags'] for row in doc['alerts'])
                    or observed != {'ordinary_counts':1, 'combined':0}):
                raise ValueError(f'Site loader {mode} did not retain the ordinary request path: {observed}')
            profiles[mode] = observed
    return profiles


def run(args, lab, env, admin, cmd, sql, unused, driver):
    source = SOURCES[args.variant]
    product, wheel = install(lab, source)
    sql('seed', "ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed', 'CREATE EXTENSION pg_stat_statements')
    with closing(psycopg2.connect(db_url('seed',lab),user=env['PGUSER'],password=env['PGPASSWORD'])) as seed_conn:
        with seed_conn.cursor() as cur:
            seed_manifest = verify_seed(cur, args.rows)
    with (lab/'conf.py').open('a') as file:
        file.write(f'\nFASTPATH_PAIRED_COUNTS = {args.paired!r}\n')
        file.write(f"\nCUSTOMER_VIEWS=True\nBASE_URL='https://desk.invalid'\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\n"
                   "FASTPATH_CONSISTENT_FIRST_PAGE=os.environ.get('ONE_PAGE')=='on'\n")
    pause_after_query(lab)
    joint.SCOPES.update(SCOPES)
    tokens={k:joint.token(env,k) for k in SCOPES}
    output=[]
    signatures={}
    sites={}
    physical={}
    for repeat in range(1 if args.smoke else 2):
        for indexed in ((False,True) if repeat==0 else (True,False)):
            cmd('createdb','-T','seed','sample')
            try:
                if indexed:
                    sql('sample',"""CREATE INDEX count_cover ON alerts(customer,status,severity) INCLUDE(last_receive_time);
                        CREATE INDEX list_order ON alerts(last_receive_time DESC,id); VACUUM ANALYZE alerts;""")
                uri=db_url('sample',lab)
                with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn:
                    conn.autocommit=True
                    with conn.cursor() as cur:
                        cur.execute("SELECT pg_database_size(current_database()),pg_total_relation_size('alerts'),current_setting('shared_buffers'),current_setting('work_mem'),current_setting('max_parallel_workers_per_gather')")
                        physical[str(indexed)]=list(cur.fetchone())
                        if not sites:
                            sites=verify_site_loaders(lab,product,env,admin,uri,tokens['large'],cur)
                        for rtt in ((0,) if args.smoke else (0,50)):
                            relay=delayed_pg_socket(lab/f'.s.PGSQL.{DB_PORT}',rtt) if rtt else nullcontext(None)
                            with relay as relay_port:
                                target=uri if not relay_port else f'postgresql://127.0.0.1:{relay_port}/sample?sslmode=disable'
                                for combined in ((False,True) if repeat==0 else (True,False)):
                                    with TemporaryDirectory(dir=lab) as barrier:
                                        local=dict(env,ONE_PAGE='on' if combined else 'off',LAB_PAUSES=barrier)
                                        with lab_api(product,lab,local,admin,target) as port:
                                            cur.execute('SELECT pg_stat_statements_reset()')
                                            timings={}
                                            for role in CASES:
                                                binds=(SCOPES[role],joint.CUTOFF)
                                                cur.execute('SELECT severity,status,count(*) FROM alerts WHERE customer=ANY(%s) AND last_receive_time<=%s::timestamp GROUP BY 1,2',binds)
                                                severities, statuses = {}, {}
                                                for severity, status, number in cur.fetchall():
                                                    severities[severity]=severities.get(severity,0)+number
                                                    statuses[status]=statuses.get(status,0)+number
                                                total = sum(statuses.values())
                                                cur.execute('SELECT id,customer FROM alerts WHERE customer=ANY(%s) AND last_receive_time<=%s::timestamp ORDER BY last_receive_time DESC LIMIT 100',binds)
                                                rows=cur.fetchall()
                                                for n in ((10,) if args.smoke else (10,100)):
                                                    key=f'{role}/{n}'
                                                    params={'page-size':n,'sort-by':'lastReceiveTime','to-date':joint.CUTOFF}
                                                    samples=[]
                                                    for _ in range(1 if args.smoke else 4):
                                                        data,ms=public_page(port,tokens[role],params)
                                                        if ([(a['id'],a['customer']) for a in data['alerts']] != [r[:2] for r in rows[:n]] or
                                                                data['total']!=total or data['statusCounts']!=statuses or
                                                                data['severityCounts']!=severities):
                                                            raise ValueError('Incorrect public list, scope, or counts')
                                                        if not rows and not data.pop('lastTime',None):
                                                            raise ValueError('Missing request-time timestamp on empty page')
                                                        digest=sha256(json.dumps(data,sort_keys=True).encode()).hexdigest()
                                                        if signatures.setdefault(key,digest)!=digest:
                                                            raise ValueError('Static response changed across page methods: '+key)
                                                        samples.append(ms)
                                                    timings[key]=samples
                                            observed=summaries(cur)
                                            if (observed['combined']>0) != combined or (observed['ordinary_counts']>0)==combined:
                                                raise ValueError(f'Wrong recorded statements: {observed}')
                                            plans={}
                                            if rtt==0:
                                                for role in CASES:
                                                    public_page(port,tokens[role],{'page-size':10,'sort-by':'lastReceiveTime','to-date':joint.CUTOFF},'plan-'+role)
                                                    types = ('combined',) if combined else ('counts','list')
                                                    plans[role]={name:json.loads((Path(barrier)/f'plan-{role}-{name}.json').read_text()) for name in types}
                                            changed=synchronized_changes(port,tokens['large'],cur,Path(barrier),combined)
                                            cur.execute("UPDATE alerts SET status='open' WHERE resource='snapshot-canary'")
                                        output.append(dict(repeat=repeat+1,indexed=indexed,rtt_ms=rtt,combined=combined,
                                                           samples_ms=timings,statements=observed,concurrent=changed,plans=plans))
            finally:
                cmd('dropdb','sample')
    return dict(driver=driver,application=source,variant=args.variant,paired=args.paired,wheel_sha256=wheel,postgres=cmd('postgres','--version'),
                rows=args.rows,seed=seed_manifest,physical_size_and_limits=physical,http_digests=signatures,site_loaders=sites,runs=output)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',required=True,action='store_true')
    parser.add_argument('--paired',action='store_true')
    parser.add_argument('--variant',choices=SOURCES,default='lateral')
    parser.add_argument('--smoke',action='store_true')
    parser.add_argument('--rows',type=int,choices=(100000,1000000),default=100000)
    args=parser.parse_args()
    if args.smoke:
        args.rows=1000
    with TemporaryDirectory(prefix='fp-page-') as lab:
        print(json.dumps(matrix(Path(lab),args,experiment=lambda *a:run(args,*a),
                                fixture=page_fixture,fixture_timeout=300),separators=(',',':')))
