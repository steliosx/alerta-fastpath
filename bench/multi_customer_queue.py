"""Verify and time the first two pages of the authorized queue for joint customer desks."""
import argparse
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch
from urllib.parse import urlencode

import jwt
import psycopg2
sys.path.insert(0, str(Path(__file__).resolve().parent))
from operator_browser import lab_api
from pool_matrix import db_url, matrix

CUTOFF = '2027-01-01T00:00:00.000000Z'
AUDIENCE = 'joint-desk.invalid'
SCOPES = {'two_busy':['desk01','desk02'], 'skewed':['large','desk01'], 'eight':[f'desk{i:02}' for i in range(8)],
          'sixteen':[f'desk{i:02}' for i in range(16)], 'duplicate':['desk01','desk01','desk02'],
          'missing':['absent','other absent'], 'seventeen':[f'desk{i:02}' for i in range(17)],
          'one':['desk01'], 'all':[]}
INDEX = 'CREATE INDEX queue_order ON alerts(customer,last_receive_time DESC,id DESC)'


def token(env, name):
    now=int(time.time())
    return jwt.encode({'sub':'multi-'+name, 'typ':'Bearer','iss':'https://joint-desk.invalid',
        'preferred_username':name+'@example.invalid','aud':AUDIENCE,'iat':now,'nbf':now,'exp':now+3600,
        'customers':SCOPES[name],'scope':'read:alerts'},env['SECRET_KEY'],algorithm='HS256')


def get(port, auth, params):
    with closing(HTTPConnection('127.0.0.1',port,timeout=10)) as c:
        start=time.monotonic()
        c.request('GET','/alerts/queue?'+urlencode(params),headers={'Authorization':auth})
        reply=c.getresponse()
        raw=reply.read(1024*1024+1)
        if len(raw)>1024*1024:
            raise ValueError('Unexpected response size')
        return reply.status,json.loads(raw),(time.monotonic()-start)*1000


def oracle(cur, scope):
    where = ' AND customer=ANY(%(scope)s)' if scope else ''
    cur.execute('SELECT id,customer FROM alerts WHERE last_receive_time<=%(cutoff)s::timestamp'+where+
                ' ORDER BY last_receive_time DESC,id DESC LIMIT 201',{'scope':scope,'cutoff':CUTOFF})
    return list(cur)


def explain(export):
    sys.path.insert(0,str(export))
    import alerta
    from alerta.app import db
    from alerta.fastpath import create_app
    from alerta.views.queue import _filtered_query
    from flask import g
    from werkzeug.datastructures import MultiDict
    assert Path(alerta.__file__).resolve().parent==export/'alerta'
    app=create_app()
    results={}
    with app.test_request_context('/'), closing(psycopg2.connect(os.environ['DATABASE_URL'])) as conn, conn.cursor() as cur:
        for name,scope in SCOPES.items():
            g.customers=scope
            query=_filtered_query(MultiDict(),{},CUTOFF,ordered_page=True)
            with patch.object(db,'_fetchall',return_value=[]) as read:
                db.get_operator_queue(query,11)
                statement, bindings=read.call_args.args
            cur.execute('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+statement,bindings)
            root=cur.fetchone()[0][0]['Plan']
            nodes=[]
            def visit(node):
                nodes.append({'kind':node['Node Type'],'index':node.get('Index Name'), 'loops':node['Actual Loops'],
                              'rows_per_loop':node['Actual Rows']})
                for child in node.get('Plans',[]):
                    visit(child)
            visit(root)
            results[name]={'split':'CROSS JOIN LATERAL' in statement,'nodes':nodes,
                           'shared_blocks':root['Shared Hit Blocks']+root['Shared Read Blocks']}
    print(json.dumps({'active':app.extensions.get('fastpath.multi_customer_queue',False),'scopes':results}))


def suite(port, auth, cur, samples):
    all_samples={}
    digest=sha256()
    for name,scope in SCOPES.items():
        truth=oracle(cur,scope)
        for size in (10,100):
            args={'as-of':CUTOFF,'page-size':size}
            for page in range(2):
                ms=[]
                for _ in range(samples if size==10 else 1):
                    code,data,t=get(port,auth[name],args)
                    expected=truth[size*page:size*(page+1)]
                    got=[(r['id'],r['customer']) for r in data['alerts']]
                    if code!=200 or got!=expected or data['more']!=(len(truth)>size*(page+1)):
                        raise ValueError('Queue membership, seek or lookahead mismatch for '+name)
                    ms.append(round(t,3))
                digest.update(json.dumps([name,size,page,data['alerts'],data['more']],sort_keys=True).encode())
                if size==10:
                    all_samples[f'{name}/{page+1}']={'ms':ms,'p50_ms':round(statistics.median(ms),3),
                                                    'p95_ms':sorted(ms)[math.ceil(len(ms)*.95)-1]}
                if not data['more']:
                    break
                args['cursor']=data['nextCursor']
                if name=='two_busy' and page==0 and get(port,auth['skewed'],args)[0]!=400:
                    raise ValueError('Cursor accepted for different principal and scope')
    return {'http':all_samples,'ordered_page_digest':digest.hexdigest()}


def index_controls(export):
    sys.path.insert(0,str(export))
    from alerta.database.backends.postgres.base import Backend
    with closing(psycopg2.connect(os.environ['DATABASE_URL'])) as conn, conn.cursor() as cur:
        cur.execute('CREATE TEMP TABLE alerts(id text PRIMARY KEY, customer text, last_receive_time timestamp)')
        layouts={
            'missing':('',False),
            'partial':(INDEX+" WHERE customer='large'",False),
            'different_order':('CREATE INDEX queue_order ON alerts(customer,last_receive_time DESC,id ASC)',False),
            'different_keys':('CREATE INDEX queue_order ON alerts(last_receive_time,customer,id)',False),
            'nondefault_id_comparison':('CREATE INDEX queue_order ON alerts(customer,last_receive_time DESC,id text_pattern_ops DESC)',False),
            'complete':(INDEX,True),
        }
        # Use an ordinary private table: temporary tables intentionally do not qualify.
        cur.execute('CREATE SCHEMA guard_trial')
        cur.execute('CREATE TABLE guard_trial.alerts(LIKE pg_temp.alerts INCLUDING INDEXES)')
        cur.execute('SET LOCAL search_path=guard_trial, pg_temp, pg_catalog')
        checked={}
        for label,(ddl,expected) in layouts.items():
            if ddl:
                cur.execute(ddl)
            checked[label]=Backend._has_customer_queue_index(conn)
            if checked[label]!=expected:
                raise RuntimeError('Ordering-index admission mismatch: '+label)
            if ddl:
                cur.execute('DROP INDEX queue_order')
        print(json.dumps(checked))


def changing_membership(port, auth, conn):
    # The first continuation must honor transfers, deletions and newer receipts.
    params={'as-of':CUTOFF,'page-size':10}
    scope=SCOPES['skewed']
    with conn.cursor() as cur:
        before=oracle(cur,scope)
        if len(before)<24:
            raise RuntimeError('Mutable fixture is too small')
        code,first,_=get(port,auth['skewed'],params)
        if code!=200 or [r['id'] for r in first['alerts']]!=[i for i,c in before[:10]]:
            raise RuntimeError('Unexpected first mutable page')
        cur.execute('UPDATE alerts SET customer=%s WHERE id=%s',('foreign',before[10][0]))
        cur.execute('DELETE FROM alerts WHERE id=%s',(before[11][0],))
        cur.execute("UPDATE alerts SET last_receive_time=timestamp '2031-01-01' WHERE id=%s",(before[12][0],))
        after=oracle(cur,scope)
        code,page,_=get(port,auth['skewed'],dict(params,cursor=first['nextCursor']))
        if code!=200 or [(r['id'],r['customer']) for r in page['alerts']]!=after[10:20]:
            raise RuntimeError('Continuation returned stale membership or ordering')
    return {'transferred':1,'deleted':1,'newer_than_cutoff':1,'verified_continuation_rows':10}


def run(args,lab,env,admin,cmd,sql,unused,revision):
    sql('seed',"""UPDATE alerts SET customer=CASE WHEN n%257=0 THEN NULL WHEN n%2=0 THEN 'large'
                    ELSE 'desk'||lpad(((n/2)%64)::text,2,'0') END,
               last_receive_time=CASE WHEN n%991=0 THEN timestamp '2030-01-01'
                                      WHEN n%997=0 THEN NULL ELSE date_trunc('minute',last_receive_time) END
               FROM (SELECT id AS row_id, substring(resource FROM 6)::integer AS n FROM alerts) fixture
               WHERE id=row_id; VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as conf:
        conf.write(f"\nCUSTOMER_VIEWS=True\nOAUTH2_CLIENT_ID={AUDIENCE!r}\nFASTPATH_MULTI_CUSTOMER_QUEUE=os.environ.get('JOINT_DESK')=='yes'\n")
    auth={name:('Key '+admin if name=='all' else 'Bearer '+token(env,name)) for name in SCOPES}
    arms=[('stock_off','',False),('stock_on','',True),('indexed_off',INDEX,False),('indexed_on',INDEX,True)]
    evidence=[]
    controls=json.loads(subprocess.check_output([sys.executable,'-I',str(Path(__file__).resolve()),'--index-controls',str(lab/'candidate')], env=dict(env,DATABASE_URL=db_url('seed',lab)),text=True,cwd=lab,timeout=30))
    for rep in range(args.repeats):
        for label,ddl,on in (arms if rep%2==0 else reversed(arms)):
            cmd('createdb','-T','seed','sample')
            try:
                if ddl:
                    sql('sample',ddl+'; ANALYZE alerts')
                uri=db_url('sample',lab)
                app_env=dict(env,DATABASE_URL=uri,JOINT_DESK='yes' if on else 'no',GUNICORN_CMD_ARGS='--no-control-socket')
                plans=json.loads(subprocess.check_output([sys.executable,'-I',str(Path(__file__).resolve()),'--plans',str(lab/'candidate')],
                                                         env=app_env,text=True,cwd=lab,timeout=90))
                assert plans['active']==(label=='indexed_on')
                for name,scope in SCOPES.items():
                    assert plans['scopes'][name]['split']==(plans['active'] and 2<=len(scope)<=16)
                with lab_api(lab/'candidate',lab,app_env,admin,uri) as port, closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn, conn.cursor() as cur:
                    conn.autocommit=True
                    result=suite(port,auth,cur,args.samples)
                    result['live_changes']=changing_membership(port,auth,conn)
                result.update(arm=label,repetition=rep+1,plans=plans)
                evidence.append(result)
                if len({x['ordered_page_digest'] for x in evidence})!=1:
                    raise ValueError('Arms do not agree on ordered IDs, tenant ownership or lookahead')
                print('Verified',label,rep+1,file=sys.stderr,flush=True)
            finally:
                cmd('dropdb','sample')
    return {'source':revision,'rows':args.rows,'samples':args.samples,'postgres':cmd('postgres','--version'),'index_controls':controls,'runs':evidence}


if __name__=='__main__':
    if len(sys.argv)==3 and sys.argv[1]=='--index-controls':
        index_controls(Path(sys.argv[2]));sys.exit()
    if len(sys.argv)==3 and sys.argv[1]=='--plans':
        explain(Path(sys.argv[2]));sys.exit()
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',required=True,action='store_true')
    p.add_argument('--smoke',action='store_true')
    args=p.parse_args()
    args.rows,args.samples,args.repeats=(1000,2,1) if args.smoke else (100000,20,2)
    with TemporaryDirectory(prefix='fp-joint-') as path:
        print(json.dumps(matrix(Path(path),args,experiment=lambda *v:run(args,*v)),separators=(',',':')))
