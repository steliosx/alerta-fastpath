"""Prove public strict-date behavior and count actual PostgreSQL alert searches on installed wheels."""
import argparse
from collections import Counter
from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
import time
from urllib.parse import urlencode

import jwt
import psycopg2

from filtered_queue_admission import install
from multi_customer_queue import AUDIENCE, token
from operator_browser import lab_api
from pool_matrix import db_url, matrix, row_id


BASE='41e5fb6e1109ac88361d47e9c172af4875eaeeb1'
NEW='79b60dbaf6b91b4df8c38478391f72e101c93290'
AT='2025-01-01T00:00:40.123000Z'
BEFORE='2025-01-01T00:00:40.122999Z'
AFTER='2025-01-01T00:00:40.123001Z'
LAST='2025-01-01T00:00:40.123999Z'
NEXT_MS='2025-01-01T00:00:40.124000Z'
BAD='2025-01-01T00:00:40Z'
START='0001-01-01'
PROFILES=[('upstream',BASE,None,False,''),('default',NEW,None,False,''),('off',NEW,False,False,''),
          ('strict',NEW,True,False,''),('coherent',NEW,True,True,''),
          ('site-builder',NEW,True,False,'builder'),('site-parser',NEW,True,False,'datetime')]


def site_hooks(lab):
    wrapper=lab/'lab_app.py'
    hook="""
    if os.environ.get('LAB_DATE_SITE'):
        from alerta.app import qb
        from alerta.utils.format import DateTime
        replacement = '2025-01-01T00:00:40.123000Z'
        if os.environ['LAB_DATE_SITE'] == 'builder':
            original = qb.alerts.from_params
            def normalize(params, customers=None, query_time=None):
                values = params.copy()
                for k in ['from-date','to-date']:
                    if values.get(k)=='site-bound':
                        values.setlist(k,[replacement])
                return original(values,customers=customers,query_time=query_time)
            qb.alerts.from_params = staticmethod(normalize)
        else:
            original = DateTime.parse
            DateTime.parse = staticmethod(lambda s: original(replacement if s=='site-bound' else s))
"""
    wrapper.write_text(wrapper.read_text().replace('    return app',hook+'    return app'))


def tx(port, key, route, params):
    pairs=[('page-size',10)]
    if route=='/alerts': pairs.append(('sort-by','lastReceiveTime'))
    path=route+'?'+urlencode([*pairs,*params])
    headers={'Authorization':'Bearer '+key} if key else {}
    with closing(HTTPConnection('127.0.0.1',port,timeout=8)) as con:
        start=time.perf_counter_ns()
        con.request('GET',path,headers=headers)
        resp=con.getresponse(); raw=resp.read()
        return resp.status,json.loads(raw),round((time.perf_counter_ns()-start)/1e6,4)


def sql_truth(cur,low,high):
    cur.execute('''SELECT id,severity,status FROM alerts WHERE customer='desk01' AND last_receive_time>%s::timestamp
                   AND last_receive_time<=%s::timestamp ORDER BY last_receive_time DESC,id DESC''',(low,high))
    got=cur.fetchall()
    return dict(ids=[r[0] for r in got[:10]],total=len(got),severity=dict(Counter(r[1] for r in got)),status=dict(Counter(r[2] for r in got)))


def search_calls(cur):
    cur.execute("SELECT query,calls FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())")
    out=Counter()
    for sql,num in cur.fetchall():
        if not re.search(r'\b(?:FROM|JOIN|UPDATE|INTO)\s+(?:"?public"?\.)?"?alerts"?\b',sql,re.I):
            continue
        prefix=sql.strip()
        if prefix.startswith('WITH first_page_counts'): kind='coherent'
        elif prefix.startswith('SELECT severity, status, GROUPING'): kind='counts'
        elif ' AS "lastReceiveTime"' in prefix and prefix.startswith('SELECT id, resource, event, environment'): kind='queue'
        elif prefix.startswith('SELECT id, resource, event, environment'): kind='full'
        else: kind='other'
        out[kind]+=num
    return dict(out)


def body_ok(doc,truth,queue):
    rows=doc['alerts']
    if doc['status']!='ok' or [r['id'] for r in rows]!=truth['ids'] or any(r['customer']!='desk01' for r in rows):
        raise ValueError('Incorrect tenant/ID result')
    if not queue and (doc['total']!=truth['total'] or doc['severityCounts']!=truth['severity'] or doc['statusCounts']!=truth['status']):
        raise ValueError('Mismatch in exact search and distribution counts')


def cases(strict, custom):
    # endpoint, query pairs, expected HTTP result and independently computed membership.
    arr=[]
    def add(name,params,expected,route='/alerts',subject='reader'):
        arr.append((name,route,params,subject,expected))
    add('absent',[],'current')
    add('to-equal',[('to-date',AT)],'through')
    add('to-legacy',[('to-date','2025-1-1t0:0:40.123z')],'through')
    add('lower-exclusive',[('from-date',AT)],'recent')
    add('upper-inclusive',[('from-date',BEFORE),('to-date',AT)],'edge')
    add('single-microsecond',[('from-date',AT),('to-date',AFTER)],'empty')
    add('cross-millisecond',[('from-date',LAST),('to-date',NEXT_MS)],'cross-legacy')
    add('last-microsecond',[('to-date',LAST)],'through')
    add('aligned-millisecond',[('to-date',NEXT_MS)],'through-aligned')
    add('equal-bounds',[('from-date',AT),('to-date',AT)],'empty')
    for name in ('from-date','to-date'):
        default='current'
        active='recent' if name=='from-date' else 'through'
        for tag,values,legacy in [('blank',[''],default),('whitespace',['  '],default),
              ('date-without-fraction',[BAD],default),('bad-calendar',['2025-02-30T01:00:00.0Z'],default),
              ('long-fraction',['2025-01-01T00:00:40.1230000Z'],default),('same-twice',[AT,AT],active),
              ('valid-first',[AT,BAD],active),('bad-first',[BAD,AT],default)]:
            add(name+'/'+tag,[(name,v) for v in values],400 if strict else legacy)
    add('no-auth',[('to-date',BAD)],401,subject='anonymous')
    add('wrong-scope',[('to-date',BAD)],403,subject='denied')
    add('foreign-bound',[('from-date',BEFORE),('to-date',AT),('resource','node-39')],'empty')
    add('queue-valid',[('as-of',AT)],'through','/alerts/queue')
    add('queue-next-microsecond',[('as-of',AFTER)],'through-next','/alerts/queue')
    add('queue-last-microsecond',[('as-of',LAST)],'through-last','/alerts/queue')
    add('queue-aligned-millisecond',[('as-of',NEXT_MS)],'through-aligned','/alerts/queue')
    add('queue-invalid',[('as-of',BAD)],400,'/alerts/queue')
    add('queue-repeat',[('as-of',AT),('as-of',AT)],400,'/alerts/queue')
    add('site-defined',[('to-date','site-bound')],'through' if custom else 400 if strict else 'current')
    add('count-legacy',[('to-date',BAD)],'all','/alerts/count')
    return arr


def run(args,lab,env,admin,cmd,sql,unused,driver):
    products={s:install(lab,s) for s in (BASE,NEW)}
    sql('seed',"ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed',"""CREATE EXTENSION pg_stat_statements;
      UPDATE alerts SET customer=CASE WHEN resource IN ('node-39','node-500') THEN 'other' ELSE 'desk01' END;
      UPDATE alerts SET last_receive_time=CASE resource WHEN 'node-41' THEN timestamp '2025-01-01 00:00:40.123001'
          WHEN 'node-42' THEN timestamp '2025-01-01 00:00:40.123999'
          WHEN 'node-43' THEN timestamp '2025-01-01 00:00:40.124000'
          WHEN 'node-999' THEN timestamp '9999-12-30 00:00:00' ELSE timestamp '2025-01-01 00:00:40.123000' END
          WHERE resource IN ('node-39','node-40','node-41','node-42','node-43','node-999');
      CREATE INDEX time_desk_order ON alerts(customer,last_receive_time DESC,id DESC); VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as f:
        f.write(f"\nCUSTOMER_VIEWS=True\nOAUTH2_CLIENT_ID={AUDIENCE!r}\nBASE_URL='https://desk.invalid'\n"
                "if 'LAB_DATE_SETTING' in os.environ:\n    FASTPATH_STRICT_ALERT_DATE_FILTERS=os.environ['LAB_DATE_SETTING']=='on'\n"
                "FASTPATH_CONSISTENT_FIRST_PAGE=os.environ.get('LAB_COHERENT')=='on'\n")
    site_hooks(lab)
    reader=token(env,'one')
    payload=jwt.decode(reader,options={'verify_signature':False})
    payload['scope']='write:webhooks'
    denied=jwt.encode(payload,env['SECRET_KEY'],algorithm='HS256')
    users={'reader':reader,'denied':denied,'anonymous':None}
    uri=db_url('seed',lab); results={}
    with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn:
        conn.autocommit=True
        with conn.cursor() as cur:
            cur.execute('SELECT localtimestamp'); now=cur.fetchone()[0].isoformat()
            truth={k:sql_truth(cur,l,h) for k,l,h in [('current',START,now),('through',START,AT),('recent',AT,now),
                  ('edge',BEFORE,AT),('next',AT,AFTER),('empty',AT,AT),('all',START,'9999-12-31'),
                  ('cross-legacy',AT,NEXT_MS),('cross-exact',LAST,NEXT_MS),('through-next',START,AFTER),
                  ('through-last',START,LAST),('through-aligned',START,NEXT_MS)]}
            if [truth[k]['total'] for k in ('current','through','recent','edge','next','empty')]!=[997,39,958,1,1,0]:
                raise ValueError('Fixture membership/count differs')
            if truth['all']['total']!=998:raise ValueError('Future decoy missing from unbounded standalone count')
            if truth['edge']['ids']!=[row_id(40)] or truth['next']['ids']!=[row_id(41)]:raise ValueError('Incorrect microsecond decoys')
            if truth['cross-exact']['ids']!=[row_id(43)] or truth['cross-legacy']['ids']!=[row_id(i) for i in (43,42,41)]:
                raise ValueError('Missing opposite-side millisecond decoys')
            for name,source,setting,coherent,custom in PROFILES:
                local=dict(env,LAB_DATE_SITE=custom,LAB_COHERENT='on' if coherent else 'off')
                if setting is not None: local['LAB_DATE_SETTING']='on' if setting else 'off'
                result=[]
                with lab_api(products[source][0],lab,local,admin,uri) as port:
                    for label,route,params,subject,expected in cases(setting is True and not custom,custom):
                        cur.execute('SELECT pg_stat_statements_reset()')
                        code,body,ms=tx(port,users[subject],route,params)
                        observed=search_calls(cur)
                        want=expected if isinstance(expected,int) else 200
                        rows = body.get('alerts', [])
                        record = dict(case=label, route=route, http=code, expected=expected, sql=observed,
                                      ms=ms, ids=[r['id'] for r in rows], customers=sorted({r.get('customer') for r in rows}),
                                      total=body.get('total'), severity=body.get('severityCounts'), status=body.get('statusCounts'),
                                      error=body.get('message') if code!=200 else None,
                                      physical_label={'single-microsecond':'next', 'cross-millisecond':'cross-exact',
                                                      'last-microsecond':'through-last'}.get(label, expected) if code==200 else None)
                        try:
                            if code!=want:
                                raise ValueError(f'HTTP {code} expected {want}')
                            if code==200:
                                if route=='/alerts/count':
                                    if body.get('total')!=truth[expected]['total']:
                                        raise ValueError('Unexpected count-only result')
                                else:
                                    body_ok(body,truth[expected],route=='/alerts/queue')
                                if not observed:
                                    raise ValueError('Missing physical alert query')
                                if route=='/alerts' and observed!=({'coherent':1} if coherent else {'full':1,'counts':1}):
                                    raise ValueError(f'Unexpected full query path {observed}')
                            elif observed:
                                raise ValueError(f'Unexpected search despite HTTP {code}: {observed}')
                        except (KeyError, TypeError, ValueError) as exc:
                            record['mismatch']=str(exc)
                            print(name,label,record['mismatch'],record['total'],record['ids'][:2],record['error'],file=sys.stderr)
                        result.append(record)
                results[name]=result
    return dict(driver=driver,base=BASE,candidate=NEW,wheels={k:e[1] for k,e in products.items()},python=sys.version,
                postgres=cmd('postgres','--version'),truth=truth,profiles=results)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',required=True,action='store_true')
    args=parser.parse_args()
    args.rows=1000
    with TemporaryDirectory(prefix='fp-strict-dates-') as tmp:
        print(json.dumps(matrix(Path(tmp),args,experiment=lambda *a:run(args,*a)),separators=(',',':')))
