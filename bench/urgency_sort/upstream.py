"""Measure the official PyPI server with exactly the same authenticated request on each database layout."""
from contextlib import closing,contextmanager
from datetime import datetime
from hashlib import sha256
from http.client import HTTPConnection
from importlib import metadata
import json
import os
from pathlib import Path
import platform
import secrets
import socket
import sys
from time import monotonic
from urllib.parse import urlencode

import psycopg2
import alerta

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import trial

KEY='50e3d49655e14a2361341871901b9a23a8a99658c1c93316a636f8585ab3e2df'
SOURCE='ed6795f5515b4aee264535214e05400fa332f0e1'
CASES=[('admin',1,10,True,False),('east',1,10,True,False),('both',1,10,True,False),
       ('quiet',1,10,True,False),('east',2,50,True,True),('admin',1,10,False,False),('east',1,10,False,False)]


def get(port,auth,path):
    with closing(HTTPConnection('127.0.0.1',port,timeout=25)) as c:
        start=monotonic()
        c.request('GET',path,headers={'Authorization':auth,'Accept-Encoding':'identity'})
        reply=c.getresponse()
        raw=reply.read(2**20+1)
        elapsed=round((monotonic()-start)*1000,3)
        trial.check(len(raw)<=2**20,'Unexpected body size')
        return reply.status,json.loads(raw),elapsed


def page(port,auth,case):
    _,number,size,only_open,wide=case
    args=list(trial.SORT)+[('page',number),('page-size',size)]
    if only_open: args.append(('status','open'))
    if wide: args.extend([('show-history','true'),('show-raw-data','true')])
    return get(port,auth,'/alerts?'+urlencode(args))


@contextmanager
def app(rig,env,uri):
    venv=rig/'venv'
    conf=rig/'upstream-site.py'
    conf.write_text("AUTH_REQUIRED=True\nALLOW_READONLY=False\nDATABASE_RAISE_ON_ERROR=True\nCUSTOMER_VIEWS=True\n"
        "DEBUG=False\nADMIN_USERS=['lab-admin@example.invalid']\nBASE_URL='https://desk.invalid/'\n"
        f"OAUTH2_CLIENT_ID={trial.AUD!r}\nSEVERITY_MAP={trial.CUSTOM!r}\n")
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        sock.listen(32)
        port=sock.getsockname()[1]
        # No Fastpath import, source copy, WSGI wrapper, query monkeypatch or timing middleware.
        args=[venv/'bin/gunicorn','--workers','1','--threads','2','--no-control-socket',
              '--bind',f'fd://{sock.fileno()}','alerta.app:create_app()']
        procenv=dict(env,ALERTA_SVR_CONF_FILE=str(conf),DATABASE_URL=uri)
        with trial.daemon(args,procenv,rig,rig/'upstream.log',(sock.fileno(),)) as proc:
            try:
                trial.wait_ready(proc,lambda:get(port,trial.bearer(env['SECRET_KEY'],'none'),'/alerts/count')[0]==200)
            except Exception:
                print((rig/'upstream.log').read_text()[-4000:],file=sys.stderr)
                raise
            yield port


def distribution(uri,scope):
    sql="SELECT severity,status,count(*) FROM alerts WHERE status='open'"
    binds=()
    if scope:
        sql+=' AND customer=ANY(%s::text[])'
        binds=(scope,)
    return trial.query(uri,sql+' GROUP BY 1,2',binds)


def verify_counts(port,auth,expected):
    code,data,ms=get(port,auth,'/alerts/count?status=open')
    sev,st={},{}
    for label,status,n in expected:
        sev[label]=sev.get(label,0)+n
        st[status]=st.get(status,0)+n
    trial.check(code==200 and data['status']=='ok' and isinstance(data['autoRefresh'],bool)
                and data['total']==sum(sev.values()) and data['severityCounts']==sev and data['statusCounts']==st,'Standalone live counts')
    return ms


def verify_page(port,auth,case,truth,tied=False):
    code,data,ms=page(port,auth,case)
    digest,_,_,_=trial.validate((code,data,ms,0,'stock',[]),case,truth,'stock',tied=tied)
    if tied:
        ranks_and_times=[
            (trial.CUSTOM[row['severity']],datetime.fromisoformat(row['lastReceiveTime']).replace(tzinfo=None))
            for row in data['alerts']
        ]
        trial.check(ranks_and_times==truth['rank_time'],'Order or timestamp differs at a tied boundary')
    return digest,ms


def verify_binary(rig):
    wheel=rig/'alerta_server-9.1.0-py2.py3-none-any.whl'
    trial.check(sha256(wheel.read_bytes()).hexdigest()==KEY and wheel.stat().st_size==169103,'Release wheel mismatch')
    trial.check(metadata.version('alerta-server')=='9.1.0' and Path(alerta.__file__).resolve().is_relative_to(rig/'venv'),
                'Expected installed upstream, not checkout')
    try:
        metadata.version('alerta-fastpath')
    except metadata.PackageNotFoundError:
        pass
    else:
        raise ValueError('Fastpath and upstream must not share the interpreter')
    package=Path(alerta.__file__).resolve().parent
    files=['app.py','sql/schema.sql','views/alerts.py','database/backends/postgres/base.py',
           'database/backends/postgres/utils.py','models/alert.py','utils/format.py']
    runtime={}
    for name in files:
        blob=(package/name).read_bytes()
        import subprocess
        reference=subprocess.check_output(['git','show',f'{SOURCE}:alerta/{name}'],cwd=HERE)
        trial.check(reference==blob,'Local historical reference differs from published '+name)
        runtime[name]=sha256(blob).hexdigest()
    return dict(distribution='alerta-server',version='9.1.0',wheel=wheel.name,bytes=wheel.stat().st_size,sha256=KEY,
                matching_reference_sources=runtime,python=platform.python_version(),driver=psycopg2.__version__,
                libpq=psycopg2.extensions.libpq_version(),dependencies=sorted((p.metadata['Name'],p.version) for p in metadata.distributions()))


def timed(rig,env,uri,truth,tokens):
    results={'pages':{},'standalone_counts_ms':{},'tie_digests':{}}
    for c in CASES:
        results['pages'][trial.case_name(c)]=[]
    counts={r:distribution(uri,trial.SCOPES[r]) for r in ('admin','east','both','quiet','none')}
    results['standalone_counts_ms']={r:[] for r in counts}
    with app(rig,env,uri) as port:
        for i in range(10):
            for c in CASES if i%2==0 else CASES[::-1]:
                digest,ms=verify_page(port,tokens[c[0]],c,truth[c])
                name=trial.case_name(c)
                if i>=2: results['pages'][name].append(ms)
                trial.check(results.setdefault('full_body_digests',{}).setdefault(name,digest)==digest,'Changed stable full body')
            for role in counts:
                ms=verify_counts(port,tokens[role],counts[role])
                if i>=2: results['standalone_counts_ms'][role].append(ms)
        for role in ('aliases','ties','edge','before','imports','none'):
            for number in ((1,2) if role in ('ties','aliases','before','edge') else (1,)):
                c=(role,number,10,False,False)
                digest,_=verify_page(port,tokens[role],c,trial.oracle(uri,trial.CUSTOM,c),
                                     tied=role in ('ties','edge') or (role=='before' and number==1))
                results['tie_digests'][trial.case_name(c)]=digest
        trial.check(get(port,'','/alerts/count?status=open')[0]==401,'Anonymous count')
        trial.check(get(port,'','/alerts?sort-by=severity&status=open')[0]==401,'Anonymous list')
    return results


def main(rig):
    server=verify_binary(rig)
    env=dict(os.environ,SECRET_KEY=secrets.token_hex(32))
    catalog=trial.db_url('postgres',rig)
    tokens={r:trial.bearer(env['SECRET_KEY'],r) for r in trial.SCOPES}
    populations=[]
    with trial.cluster(rig,env) as pg:
        trial.seed(rig,env,upstream=True)
        for label,condition in [('rare',"i%997=0"),('quarter',"i%401<100")]:
            name='base_'+label
            trial.query(catalog,f'CREATE DATABASE {name} TEMPLATE seed STRATEGY FILE_COPY')
            base=trial.db_url(name,rig)
            trial.query(base,"UPDATE alerts SET status=CASE WHEN "+
                condition.replace('i%',"substring(resource FROM 'host-(.*)')::int%")+
                " THEN 'open' ELSE 'closed' END WHERE resource LIKE 'host-%'")
            trial.query(base,'VACUUM ANALYZE alerts')
            truths={c:trial.oracle(base,trial.CUSTOM,c) for c in CASES}
            open_customers=trial.query(base,"SELECT customer,count(*) FROM alerts WHERE status='open' GROUP BY customer ORDER BY customer")
            block={'population':label,'open_customers':open_customers,'open_alerts':sum(n for _,n in open_customers),'cells':[]}
            common=None
            for rep,order in enumerate(((False,True),(True,False)),start=1):
                for indexed in order:
                    trial.query(catalog,f'CREATE DATABASE sort_lab TEMPLATE {name} STRATEGY FILE_COPY')
                    uri=trial.db_url('sort_lab',rig)
                    ix=trial.layout(rig,uri,('open_customer',) if indexed else ())
                    updates=trial.one(uri,"""WITH changed AS (UPDATE alerts SET duplicate_count=duplicate_count+1
                       WHERE substring(resource FROM 'host-(.*)')::int%13=0 RETURNING 1) SELECT count(*) FROM changed""")
                    trial.query(uri,'ANALYZE alerts')
                    result=timed(rig,env,uri,truths,tokens)
                    reports=result['full_body_digests']
                    trial.check(common is None or common==reports,'Index or visit order changed a fully ordered alert response')
                    common=reports
                    result.update(rep=rep,indexed=indexed,index=ix,dirty_updates=updates,
                        receipt_writes=trial.write_cost(uri),membership_writes=trial.write_cost(uri,switch_status=True))
                    block['cells'].append(result)
                    trial.query(catalog,'DROP DATABASE sort_lab')
                    print('Verified upstream',label,rep,indexed,file=sys.stderr,flush=True)
            populations.append(block)
    return dict(harness=trial.command(['git','rev-parse','HEAD'],env,HERE),postgres=pg,release=server,
                fixture_alerts=100135,affinity=len(os.sched_getaffinity(0)),populations=populations)


if __name__=='__main__':
    print(json.dumps(main(Path(sys.argv[1])),separators=(',',':')))
