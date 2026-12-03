"""Compare exact live counts on the public Alerta-compatible list and count routes."""
import argparse
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode
from unittest.mock import patch

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
import multi_customer_queue as joint
from operator_browser import lab_api
from pool_matrix import db_url, matrix

SCOPE = {'admin': [], 'east': ['east'], 'quiet': ['quiet'],
         'both': ['east', 'quiet'], 'missing': ['no-visible-alerts']}
CASES = [('admin', {}), ('east', {}), ('quiet', {}), ('both', {}),
         ('east', {'status': 'open'}), ('east', {'severity': 'critical'}), ('missing', {})]
CUTOFF = '2028-01-01T00:00:00.000Z'
ORDER = 'CREATE INDEX legacy_recent ON alerts(last_receive_time DESC, id)'
COUNTS = 'CREATE INDEX legacy_counts ON alerts(customer, status, severity) INCLUDE(last_receive_time)'
LAYOUTS = {'baseline': (), 'recent': (ORDER,), 'counts': (COUNTS,), 'both': (ORDER, COUNTS)}
joint.SCOPES.update(SCOPE)


def observations(statement, bindings, cur):
    cur.execute('EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) '+statement, bindings)
    plan = cur.fetchone()[0][0]
    return {'ms': plan['Execution Time'], 'plan': plan['Plan']}


def plans(export, paired, cutoff):
    sys.path.insert(0, str(export))
    from alerta.app import db
    from alerta.database.backends.postgres.utils import Alerts
    from alerta.fastpath import create_app
    from werkzeug.datastructures import MultiDict

    app = create_app()
    if bool(app.config['BENCH_PAIR_COUNTS']) != paired:
        raise RuntimeError('Unexpected aggregate variant')
    output = {}
    with app.test_request_context('/'), closing(psycopg2.connect(os.environ['DATABASE_URL'])) as conn, conn.cursor() as cur:
        for role, filters in CASES:
            args = MultiDict(dict(filters, **{'to-date': cutoff, 'sort-by': 'lastReceiveTime'}))
            query = Alerts.from_params(args, customers=SCOPE[role])
            with patch.object(db, '_fetchall', return_value=[]) as recorded:
                db.get_severity_status_counts(query)
                stmt, binds = recorded.call_args.args
                if ('GROUPING SETS' in stmt) == paired:
                    raise RuntimeError('Wrong aggregate query')
                counts = observations(stmt, binds, cur)
                db.get_alerts(query, page=1, page_size=10)
                stmt, binds = recorded.call_args.args
                page = observations(stmt+' LIMIT 10 OFFSET 0', binds, cur)
            output[case_name(role, filters)] = {'counts': counts, 'page': page}
    print(json.dumps(output))


def case_name(role, filters):
    return role + ('/'+urlencode(filters) if filters else '')


def expected(conn, role, filters):
    where = ['last_receive_time <= %s::timestamp']
    values = [CUTOFF]
    if SCOPE[role]:
        where.append('customer = ANY(%s::text[])')
        values.append(SCOPE[role])
    for key, value in filters.items():
        if key not in {'status', 'severity'}:
            raise ValueError(key)
        where.append(key+' = %s')
        values.append(value)
    condition = ' WHERE '+' AND '.join(where)
    with conn.cursor() as cur:
        distributions = []
        for field in ('severity', 'status'):
            cur.execute(f'SELECT {field}, count(*) FROM alerts'+condition+' GROUP BY 1', values)
            distributions.append(dict(cur))
        cur.execute('SELECT id,customer FROM alerts'+condition+' ORDER BY last_receive_time DESC LIMIT 10', values)
        return (*distributions, list(cur))


def read(port, token, path, params):
    with closing(HTTPConnection('127.0.0.1', port, timeout=20)) as conn:
        started = time.perf_counter()
        conn.request('GET', path+'?'+urlencode(params), headers={'Authorization':token})
        res = conn.getresponse()
        raw = res.read(1024*1024+1)
        elapsed = (time.perf_counter()-started)*1000
    if res.status != 200 or len(raw)>1024*1024:
        raise ValueError(f'Unexpected {path} response {res.status}')
    return json.loads(raw), round(elapsed, 3)


def panel(port, tokens, truth, samples):
    readings, signatures = {}, {}
    for role, filters in CASES:
        case = case_name(role, filters)
        severity, status, rows = truth[case]
        for path in ('/alerts/count', '/alerts'):
            params = dict(filters, **{'to-date':CUTOFF, 'page-size':'10', 'sort-by':'lastReceiveTime'})
            times = []
            for _ in range(samples):
                doc, ms = read(port, tokens[role], path, params)
                if (doc['status'], doc['total'], doc['severityCounts'], doc['statusCounts']) != (
                        'ok',sum(severity.values()),severity,status):
                    raise RuntimeError('Aggregate mismatch at '+case+' '+path)
                if path == '/alerts':
                    got = [(row['id'],row['customer']) for row in doc['alerts']]
                    if got != rows or doc['pages'] != (sum(severity.values())+9)//10 or doc['more']!=(sum(severity.values())>10):
                        raise RuntimeError('List membership or pagination mismatch at '+case)
                    if not rows:
                        # Stock generates this response timestamp at the time of the request.
                        if not doc.pop('lastTime', None):
                            raise RuntimeError('Missing live timestamp on an empty response')
                # Model URLs contain the ephemeral listening port on an unconfigured site.
                signature = sha256(json.dumps(doc, sort_keys=True).encode()).hexdigest()
                name = case+path
                if signatures.setdefault(name, signature) != signature:
                    raise RuntimeError('Response changed inside an arm at '+name)
                times.append(ms)
            readings[name] = times
    return readings, signatures


def trial(args, lab, env, admin, cmd, sql, baseline, source):
    sql('seed', """ALTER TABLE alerts SET (autovacuum_enabled=false);
        UPDATE alerts SET customer=CASE WHEN n%100<60 THEN 'east' WHEN n%100=97 THEN 'quiet'
              WHEN n%100=99 THEN NULL ELSE 'other' END,
            status=(ARRAY['open','open','open','ack','closed','shelved'])[1+(n%6)],
            severity=(ARRAY['normal','major','minor','warning','critical'])[1+(n%5)],
            last_receive_time=timestamp '2025-01-01'+n*interval '1 second'
        FROM (SELECT id AS row_id, substring(resource FROM 6)::integer AS n FROM alerts) fixture WHERE id=row_id;
        CREATE EXTENSION pg_visibility; VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as cfg:
        cfg.write(f"\nCUSTOMER_VIEWS=True\nBASE_URL='https://desk.invalid'\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\n"
                  "BENCH_PAIR_COUNTS=os.environ.get('PAIR_COUNTS')=='on'\n")
    tokens = {s:('Key '+admin if s=='admin' else 'Bearer '+joint.token(env,s)) for s in SCOPE}
    results = []
    for rep in range(args.repeats):
        for label, ddl in (LAYOUTS.items() if rep==0 else reversed(LAYOUTS.items())):
            cmd('createdb', '-T', 'seed', 'sample')
            try:
                for stmt in ddl:
                    sql('sample',stmt)
                sql('sample','VACUUM ANALYZE alerts')
                uri = db_url('sample',lab)
                sizes = sql('sample',"""SELECT coalesce(pg_relation_size(to_regclass('legacy_counts')),0),
                         coalesce(pg_relation_size(to_regclass('legacy_recent')),0)""").split('|')
                for state in ('vacuumed','recent_writes'):
                    if state == 'recent_writes':
                        # Spread genuine changes across the heap; retain this state's complete response as its own control.
                        sql('sample','CHECKPOINT')
                        wal_start = sql('sample','SELECT pg_current_wal_insert_lsn()')
                        sql('sample',"""UPDATE alerts SET status=CASE WHEN status='ack' THEN 'open' ELSE 'ack' END,
                            severity=CASE WHEN severity='major' THEN 'minor' ELSE 'major' END
                            WHERE substring(resource FROM 6)::integer%13=0""")
                        write_wal = int(sql('sample',f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{wal_start}'::pg_lsn)::bigint"))
                    else:
                        write_wal = None
                    visibility = sql('sample',"""SELECT all_visible,pg_relation_size('alerts')/current_setting('block_size')::bigint
                        FROM pg_visibility_map_summary('alerts')""")
                    with closing(psycopg2.connect(uri, user=env['PGUSER'],password=env['PGPASSWORD'])) as conn:
                        truth = {case_name(role,f):expected(conn,role,f) for role,f in CASES}
                    for paired in ((False,True) if rep==0 else (True,False)):
                        worker_env = dict(env, DATABASE_URL=uri, PAIR_COUNTS='on' if paired else 'off',
                                          GUNICORN_CMD_ARGS='--no-control-socket')
                        profile = json.loads(subprocess.check_output(
                            [sys.executable,'-I',str(Path(__file__).resolve()),'--plans',str(lab/'candidate'),worker_env['PAIR_COUNTS']],
                            env=worker_env,cwd=lab,text=True,timeout=120))
                        with lab_api(lab/'candidate',lab,worker_env,admin,uri) as port:
                            timings, signatures = panel(port, tokens, truth, args.samples)
                        results.append(dict(layout=label, state=state, paired=paired, rep=rep+1, samples=timings,
                                            response_sha256=signatures, plans=profile, index_bytes=dict(zip(('counts','recent'),map(int,sizes))),
                                            visibility=list(map(int,visibility.split('|'))), write_wal=write_wal))
                        print(f'Passed {rep+1} {label} {state} paired={paired}',file=sys.stderr,flush=True)
            finally:
                cmd('dropdb','sample')
    for state in ('vacuumed','recent_writes'):
        found=[r['response_sha256'] for r in results if r['state']==state]
        if any(s!=found[0] for s in found):
            raise RuntimeError('Public responses differed across layouts/aggregate methods for '+state)
    return dict(source=source, rows=args.rows, postgres=cmd('postgres','--version'), controls=CASES,
                updates_per_dirty_arm=args.rows//13, runs=results)


if __name__ == '__main__':
    if len(sys.argv)==4 and sys.argv[1]=='--plans':
        plans(Path(sys.argv[2]),sys.argv[3]=='on',CUTOFF)
    else:
        ap=argparse.ArgumentParser(description=__doc__)
        ap.add_argument('--disposable-local',action='store_true',required=True)
        ap.add_argument('--smoke',action='store_true')
        args=ap.parse_args()
        args.rows,args.samples,args.repeats=(3000,1,1) if args.smoke else (100000,5,2)
        with tempfile.TemporaryDirectory(prefix='fp-legacy-') as lab:
            print(json.dumps(matrix(Path(lab),args,experiment=lambda *v:trial(args,*v)),separators=(',',':')))
