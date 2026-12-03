"""Measure the timestamp parser and its actual authenticated PostgreSQL query routes on the same runner."""
import argparse
from collections import Counter
from contextlib import ExitStack, closing
from hashlib import sha256
from http.client import HTTPConnection
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
from urllib.parse import urlencode

import psycopg2

from filtered_queue_admission import install
from multi_customer_queue import AUDIENCE, token
from operator_browser import lab_api
from pool_matrix import db_url, matrix, row_id


SOURCES = {'baseline':'41e5fb6e1109ac88361d47e9c172af4875eaeeb1','candidate':'759faaf4bbdb9424fe8397cf0be392907aae778c'}
CUTOFF = '2025-01-01T00:00:40.123000Z'
LOWER = '2025-01-01T00:00:12.000000Z'
ROUTES = ('full','queue')


def micro(trials):
    fs = {}
    for name,(site,_) in trials.items():
        spec = spec_from_file_location(f'trial_{name}', site / 'alerta/utils/format.py')
        m = module_from_spec(spec)
        spec.loader.exec_module(m)
        fs[name] = m.DateTime.parse
    cases = {'canonical':['2024-02-29T17:41:31.' + '123456'[:i] + 'Z' for i in range(1,7)],
             'legacy':['2024-2-9t3:4:7.123z','2024-02-09t03:04:07.123z'],
             'invalid':['2024-02-30T03:04:07.123Z','2024-02-09T03:04:07Z']}
    recorded = []
    for rep in range(9):
        for name in (('baseline','candidate') if rep % 2 == 0 else ('candidate','baseline')):
            parse = fs[name]
            for case, values in cases.items():
                rejected = 0
                start = time.perf_counter_ns()
                for _ in range(2400):
                    for value in values:
                        try: parse(value)
                        except ValueError: rejected += 1
                n = len(values) * 2400
                ns = (time.perf_counter_ns()-start)/n
                if rejected != (n if case=='invalid' else 0):
                    raise ValueError('unexpected parser outcome')
                if rep:
                    recorded.append({'repeat':rep,'parser':name,'case':case,'calls':n,'ns_per_call':round(ns,1)})
    return recorded


def truth(cur, lower, upper):
    binds = ('desk01',lower,upper)
    cur.execute('''SELECT id,severity,status FROM alerts WHERE customer=%s AND last_receive_time>%s::timestamp
                   AND last_receive_time<=%s::timestamp ORDER BY last_receive_time DESC,id DESC''',binds)
    records = cur.fetchall()
    return dict(total=len(records), ids=[r[0] for r in records[:10]], severity=dict(Counter(r[1] for r in records)),
                status=dict(Counter(r[2] for r in records)))


def one(port, auth, route, upper, lower, expected, valid=True):
    query = {'page-size':10}
    if route=='full':
        query['sort-by'] = 'lastReceiveTime'
        if lower is not None: query['from-date'] = lower
        if upper is not None: query['to-date'] = upper
    elif upper is not None:
        query['as-of'] = upper
    path = ('/alerts' if route=='full' else '/alerts/queue') + '?' + urlencode(query)
    with closing(HTTPConnection('127.0.0.1',port,timeout=8)) as conn:
        start = time.perf_counter_ns()
        conn.request('GET',path,headers={'Authorization':'Bearer '+auth})
        resp = conn.getresponse()
        raw = resp.read()
        elapsed = (time.perf_counter_ns()-start)/1000000
    body=json.loads(raw)
    if not valid and route=='queue':
        if resp.status != 400 or 'Invalid queue cutoff' not in str(body):
            raise ValueError(f'Malformed cutoff returned {resp.status}: {body}')
        return elapsed, {'http_status':400, 'error':body.get('message')}, None
    if resp.status != 200 or body['status'] != 'ok':
        raise ValueError(f'Unexpected HTTP response {resp.status}: {body}')
    rows=body['alerts']
    if ([r['id'] for r in rows]!=expected['ids'] or any(r['customer']!='desk01' for r in rows)):
        raise ValueError('Authenticated page membership mismatch')
    if route=='full' and (body['total']!=expected['total'] or body['severityCounts']!=expected['severity']
                          or body['statusCounts']!=expected['status']):
        raise ValueError('Wrong public full alert counts')
    if route=='queue':
        if not body['asOf'].endswith('Z') or not body['more'] or not body.pop('nextCursor',None):
            raise ValueError('Queue cursor state missing')
        if upper is None: body.pop('asOf')
    return elapsed, {'http_status':200,'ids':expected['ids'],'total':body.get('total'),
                     'as_of':body.get('asOf')}, sha256(json.dumps(body,sort_keys=True).encode()).hexdigest()


def run(args, lab, env, admin, cmd, sql, unused, driver):
    trials={name:install(lab,sha) for name,sha in SOURCES.items()}
    with (lab/'conf.py').open('a') as f:
        f.write(f"\nCUSTOMER_VIEWS=True\nOAUTH2_CLIENT_ID={AUDIENCE!r}\nBASE_URL='https://desk.invalid'\n")
    sql('seed', """UPDATE alerts SET customer=CASE WHEN resource IN ('node-39','node-500') THEN 'other' ELSE 'desk01' END;
         UPDATE alerts SET last_receive_time=CASE resource
          WHEN 'node-40' THEN timestamp '2025-01-01 00:00:40.123000'
          WHEN 'node-41' THEN timestamp '2025-01-01 00:00:40.123001'
          ELSE timestamp '9999-12-30 00:00:00' END WHERE resource IN ('node-40','node-41','node-999');
         CREATE INDEX time_desk_order ON alerts(customer,last_receive_time DESC,id DESC); VACUUM ANALYZE alerts;""")
    uri=db_url('seed',lab)
    with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT localtimestamp'); now=cur.fetchone()[0].isoformat()
            targets={'both':truth(cur,LOWER,CUTOFF), 'fixed':truth(cur,'0001-01-01',CUTOFF),
                     'current':truth(cur,'0001-01-01',now)}
    if ([targets[k]['total'] for k in ('both','fixed','current')]!=[27,39,997]
            or targets['fixed']['ids'][0] != row_id(40) or targets['current']['ids'][0] != row_id(1000)):
        raise ValueError('Wrong independent fixture')
    controls,blocks,known_digests={},[],{}
    auth=token(env,'one')
    microdata=micro(trials)
    with ExitStack() as stack:
        ports={k:stack.enter_context(lab_api(site,lab,env,admin,uri)) for k,(site,_) in trials.items()}
        for name,port in ports.items():
            report={}
            for route in ROUTES:
                for label,stamp,valid in [('canonical',CUTOFF,True),('millis','2025-01-01T00:00:40.123Z',True),
                     ('legacy','2025-1-1t0:0:40.123z',True),('whole_seconds','2025-01-01T00:00:40Z',False),
                     ('extra_fraction','2025-01-01T00:00:40.1230000Z',False),('omitted',None,True)]:
                    key=f'{route}/{label}'; expected=targets['current' if stamp is None or not valid else 'fixed']
                    _,entry,fingerprint=one(port,auth,route,stamp,None,expected,valid)
                    report[key]=entry
                    if key not in ('queue/omitted','full/omitted') and known_digests.setdefault(key,fingerprint)!=fingerprint:
                        raise ValueError(f'Control body differs: {key}')
            controls[name]=report
        for rep in range(17):
            order=('baseline','candidate') if rep%2==0 else ('candidate','baseline')
            for name in order:
                for route in (ROUTES if rep%2==0 else ROUTES[::-1]):
                    samples=[]
                    target=targets['both' if route=='full' else 'fixed']
                    for _ in range(32):
                        ms,_,fp=one(ports[name],auth,route,CUTOFF,LOWER if route=='full' else None,target)
                        if known_digests.setdefault('timed/'+route,fp)!=fp: raise ValueError('Timed HTTP bodies diverged')
                        samples.append(round(ms,4))
                    if rep: blocks.append(dict(repeat=rep,parser=name,route=route,samples_ms=samples))
    return dict(driver=driver,sources=SOURCES,wheels={k:v[1] for k,v in trials.items()},postgres=cmd('postgres','--version'),
                python=sys.version,targets=targets,digests=known_digests,controls=controls,micro=microdata,blocks=blocks)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',required=True,action='store_true')
    args=parser.parse_args()
    args.rows=1000
    with TemporaryDirectory(prefix='fp-datetime-') as path:
        print(json.dumps(matrix(Path(path),args,experiment=lambda *a:run(args,*a)),separators=(',',':')))
