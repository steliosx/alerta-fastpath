"""A bounded authenticated GET /alerts stress test for the exact single-snapshot candidate."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime
from hashlib import sha256
from http.client import HTTPConnection
import json
import math
import os
from pathlib import Path
import socket
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from urllib.parse import urlencode

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
SOURCES={
    'lateral':'981d79156a5aa6af3fffa62d455322ab1194c180',
    'scalar':'8a3dc6ee93218a8cb7a207516fdb227d637d58c6',
    'narrow':'7da23c695b45836a79113226990a888b2616e0aa'
}
from filtered_queue_admission import install
import multi_customer_queue as joint
from pool_matrix import daemon, db_url, matrix, wait_ready

CASES = {
    'busy-latest': ('busy', 10, ['lastReceiveTime'], {}),
    'busy-filter': ('busy', 100, ['lastReceiveTime','resource'], {'status':'open'}),
    'busy-empty-search': ('busy', 10, ['lastReceiveTime'], {'resource':'missing-fixture-node'}),
    'empty-customer': ('missing', 10, ['lastReceiveTime'], {}),
    'wide-tied': ('wide', 100, ['lastReceiveTime'], {'show-raw-data':'true'}),
    'wide-stable': ('wide', 100, ['lastReceiveTime','resource'], {'show-raw-data':'true'}),
    'history-stable': ('wide', 100, ['lastReceiveTime','resource'], {'show-history':'true'}),
}


def require(condition, label):
    if not condition:
        raise RuntimeError(label)


def get(port, token, params):
    headers = {'Authorization':'Bearer '+token} if token else {}
    with closing(HTTPConnection('127.0.0.1',port,timeout=15)) as c:
        start = perf_counter()
        c.request('GET','/alerts?'+urlencode(params, doseq=True), headers=headers)
        response = c.getresponse()
        body = response.read(7*1024*1024+1)
        ms = 1000*(perf_counter()-start)
    require(len(body)<=7*1024*1024,'Body larger than bound')
    return response.status,json.loads(body),round(ms,3),len(body)


@contextmanager
def serve(product,lab,env,uri):
    api_env = dict(env,PYTHONPATH=str(product),LAB_CHECKOUT=str(product),LAB_ARM='native',LAB_POOL_SIZE='4',DATABASE_URL=uri)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        sock.listen(32)
        cmd=[Path(sys.executable).parent/'gunicorn','--workers','1','--threads','4','--bind',f'fd://{sock.fileno()}','lab_app:create_app()']
        with daemon(cmd,api_env,lab,lab/'api.log',(sock.fileno(),)) as proc:
            port=sock.getsockname()[1]
            try:
                wait_ready(proc,lambda:get(port,None,{'page-size':1})[0]==401)
            except RuntimeError:
                messages=(lab/'pg.log').read_text().splitlines()
                for line in [v for v in messages if 'FATAL:' in v or 'ERROR:' in v][-3:]:
                    print(line.split('LOG:')[-1],file=sys.stderr)
                raise
            yield port


def collect(cur):
    cur.execute("""SELECT query,calls,mean_exec_time,min_exec_time,max_exec_time,shared_blks_hit,shared_blks_read,
                          temp_blks_read,temp_blks_written
                     FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())""")
    rows={}
    for sql, calls, avg, low, high, hits, reads, tmpread, tmpwrite in cur:
        name = ('combined' if sql.lstrip().startswith(('WITH first_page_counts AS','WITH first_page_candidates AS')) else
                'count' if sql.lstrip().startswith('SELECT severity, status, GROUPING') else
                'page' if sql.lstrip().startswith('SELECT id, resource, event, environment, severity, correlate, status') else None)
        if name:
            require(name not in rows,'Ambiguous statement fingerprint '+name)
            rows[name] = dict(calls=calls,avg_ms=round(avg,3),min_ms=round(low,3),max_ms=round(high,3),
                              hits=hits,reads=reads,temp_reads=tmpread,temp_writes=tmpwrite)
    return rows


def truth(cur,case):
    role,limit,sort,params=CASES[case]
    where="customer=ANY(%s) AND last_receive_time<=%s::timestamp"
    args=[joint.SCOPES[role],joint.CUTOFF]
    for key in ('resource','status'):
        if key in params:
            where+=f' AND {key}=%s'
            args.append(params[key])
    cur.execute('SELECT severity,status,count(*) FROM alerts WHERE '+where+' GROUP BY 1,2',args)
    sev,st={},{}
    for s,t,n in cur:
        sev[s]=sev.get(s,0)+n
        st[t]=st.get(t,0)+n
    cur.execute('SELECT id,resource,last_receive_time FROM alerts WHERE '+where+
                ' ORDER BY last_receive_time DESC,resource ASC',args)
    items=list(cur)
    return dict(total=sum(sev.values()),sev=sev,st=st,all_ids={r[0]:(r[1],r[2]) for r in items},first=items[:limit])


def verify(doc,case,oracle):
    role,limit,sort,params=CASES[case]
    rows=doc['alerts']
    require(doc['total']==oracle['total'] and doc['severityCounts']==oracle['sev'] and doc['statusCounts']==oracle['st'],'Counts or total '+case)
    require(len(rows)==len(oracle['first']) and doc['page']==1 and doc['pageSize']==limit and doc['more']==(oracle['total']>limit),'Pagination '+case)
    require(len(set(r['id'] for r in rows))==len(rows),'Duplicate ID')
    for row in rows:
        source=oracle['all_ids'].get(row['id'])
        require(source and source[0]==row['resource'] and row['customer'] in joint.SCOPES[role],'Visibility or identity')
        require(datetime.fromisoformat(row['lastReceiveTime']).replace(tzinfo=None)==source[1],'Timestamp')
        if 'show-raw-data' in params: require(len(row['rawData'])==16384,'Truncated raw data')
        if 'show-history' in params: require(len(row['history'])==64,'Truncated history')
    if case == 'wide-tied':
        # All 400 eligible imports share their time. The API specifies no ID ordering for that sort.
        require([oracle['all_ids'][r['id']][1] for r in rows]==[r[2] for r in oracle['first']],'Tied order')
    else:
        require([r['id'] for r in rows]==[r[0] for r in oracle['first']],'Order differs '+case)
    if not rows:
        require(doc['lastTime'] and doc['message']=='not found','Empty response')
        doc=dict(doc,lastTime='<current request>')
    return sha256(json.dumps(doc,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def measure(port,token,cur,case,expected,hashes,combined,*,timeout=0,n=10):
    _,limit,sort,params=CASES[case]
    parameters=dict(params,**{'page-size':limit,'sort-by':sort,'to-date':joint.CUTOFF})
    samples=[]
    status=[]
    sizes=[]
    errors=[]
    for step in range(n+1):
        if step==1: cur.execute('SELECT pg_stat_statements_reset()')
        code,data,ms,size=get(port,token,parameters)
        if code==200:
            digest=verify(data,case,expected)
            if case!='wide-tied':
                require(hashes.setdefault(case,digest)==digest,'Full response changed '+case)
        else:
            # The negative test is accepted only when PostgreSQL explicitly names the configured timeout.
            require(timeout and not (200<=code<300) and 'statement timeout' in json.dumps(data).lower(),
                    f'Unexpected response {code}: {str(data)[:300]}')
        if step:
            samples.append(ms)
            status.append(code)
            sizes.append(size)
            if code!=200:
                errors.append('statement_timeout')
    statements=collect(cur)
    if not timeout:
        require(set(statements)==({'combined'} if combined else {'count','page'}),'Unexpected statement fingerprint '+str(statements))
        require(all(s['calls']==n for s in statements.values()),'Incorrect measured SQL count')
    return dict(http_ms=samples,http_status=status,bytes=sizes,errors=errors,sql=statements)


def run(args,lab,env,admin,cmd,sql,_,driver):
    product,wheel=install(lab,SOURCES[args.variant])
    sql('seed',"ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed',"""CREATE EXTENSION pg_stat_statements;
    UPDATE alerts SET customer=CASE WHEN n>99600 THEN 'wide' WHEN n%5=0 THEN 'other' ELSE 'busy' END,
        last_receive_time=CASE WHEN n>99600 THEN timestamp '2025-08-01' ELSE timestamp '2025-01-01'+n*interval '1 second' END
    FROM (SELECT id AS aid,substr(resource,6)::int n FROM alerts) f WHERE aid=id;
    UPDATE alerts a SET raw_data=(SELECT string_agg(md5(a.id||k::text),'') FROM generate_series(1,512) k),
        history=ARRAY(SELECT ROW(a.id,a.event,a.severity,a.status,'1',md5(k::text),'note',
                  timestamp '2025-01-01'+k*interval '1 minute','Desk',3600)::history FROM generate_series(1,64) k)
    WHERE customer='wide';
    VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as config:
        config.write(f"\nCUSTOMER_VIEWS=True\nBASE_URL='https://desk.invalid'\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\n"
                     "FASTPATH_CONSISTENT_FIRST_PAGE=os.environ.get('ONE_PAGE')=='on'\n")
    joint.SCOPES.update({role:[role] for role in ('busy','wide','missing')})
    tokens={role:joint.token(env,role) for role in ('busy','wide','missing')}
    hashes={}
    matrix_rows=[]
    exploratory=[]
    heldout=[]
    schema={}
    for indexed in (False,True):
        cmd('createdb','-T','seed','sample')
        uri=db_url('sample',lab)
        try:
            if indexed:
                sql('sample',"""CREATE INDEX match_page ON alerts(customer,last_receive_time DESC,resource);
                    CREATE INDEX match_count ON alerts(customer,status,severity) INCLUDE(last_receive_time);
                    CREATE INDEX match_resource ON alerts(customer,resource);
                    VACUUM ANALYZE alerts;""")
            with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as monitor:
                monitor.autocommit=True
                with monitor.cursor() as cur:
                    oracle={case:truth(cur,case) for case in CASES}
                    for wm in ('4MB','128kB'):
                        sql('sample',f"ALTER DATABASE sample SET work_mem='{wm}'")
                        for repeat,order in enumerate(((False,True),(True,False))):
                            for combined in order:
                                active=dict(env,ONE_PAGE='on' if combined else 'off')
                                with serve(product,lab,active,uri) as port:
                                    found={case:measure(port,tokens[CASES[case][0]],cur,case,oracle[case],hashes,combined)
                                           for case in (list(CASES) if repeat==0 else reversed(CASES))}
                                matrix_rows.append(dict(indexed=indexed,work_mem=wm,repeat=repeat,combined=combined,cases=found))
                        print('Validated',indexed,wm,file=sys.stderr,flush=True)
                    if not indexed:
                        # Choose a timeout from a predeclared public case and normal runner defaults, before independent repetitions.
                        chosen='busy-filter'
                        baselines=[r for r in matrix_rows if not r['indexed'] and r['work_mem']=='4MB']
                        legacy=max(median(r['cases'][chosen]['sql'][k]['avg_ms'] for r in baselines if not r['combined']) for k in ('count','page'))
                        together=median(r['cases'][chosen]['sql']['combined']['avg_ms'] for r in baselines if r['combined'])
                        deadline=max(5,int(math.ceil((legacy+together)/2)))
                        exploratory.append(dict(case=chosen,legacy_slower_statement_ms=legacy,combined_ms=together,timeout_ms=deadline))
                        sql('sample',"ALTER DATABASE sample SET work_mem='4MB'")
                        for deadline in sorted({deadline, 86, 150}):
                            for rep,order in enumerate(((True,False),(False,True))):
                                for combined in order:
                                    active=dict(env,ONE_PAGE='on' if combined else 'off')
                                    with serve(product,lab,active,uri+'&'+urlencode({'options':f'-cstatement_timeout={deadline}ms'})) as port:
                                        result=measure(port,tokens['busy'],cur,chosen,oracle[chosen],hashes,combined,timeout=deadline,n=12)
                                    heldout.append(dict(repeat=rep,combined=combined,case=chosen,timeout_ms=deadline,**result))
                    else:
                        sql('sample', """CREATE TYPE lab_import_severity AS ENUM ('critical','normal');
                            ALTER TABLE alerts ALTER COLUMN severity TYPE lab_import_severity USING severity::lab_import_severity;
                            ANALYZE alerts;""")
                        case='wide-stable'
                        oracle=truth(cur,case)
                        _,limit,sort,params=CASES[case]
                        for flag in (False,True):
                            with serve(product,lab,dict(env,ONE_PAGE='on' if flag else 'off'),uri) as port:
                                status,body,_,_=get(port,tokens['wide'],dict(params,**{'to-date':joint.CUTOFF,'sort-by':sort,'page-size':limit}))
                            require(status==200 and len(body['alerts'])==100,'Custom enum smoke failed')
                            if not flag:
                                verify(body,case,oracle)
                            schema['on' if flag else 'off']=dict(expected=oracle['sev'],actual=body['severityCounts'],
                                expected_total=oracle['total'],actual_total=body['total'],names_match=body['severityCounts']==oracle['sev'])
        finally:
            cmd('dropdb','sample')
    return dict(harness=driver,variant=args.variant,application=SOURCES[args.variant],wheel_sha256=wheel,postgres=cmd('postgres','--version'),
                rows=args.rows,cpus=len(os.sched_getaffinity(0)),digests=hashes,runs=matrix_rows,calibration=exploratory,deadlines=heldout,site_enum=schema)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',required=True,action='store_true')
    parser.add_argument('--variant', choices=SOURCES, required=True)
    args=parser.parse_args()
    args.rows=100000
    with TemporaryDirectory(prefix='fp-tail-risk-') as lab:
        print(json.dumps(matrix(Path(lab),args,experiment=lambda *a:run(args,*a)),separators=(',',':')))
