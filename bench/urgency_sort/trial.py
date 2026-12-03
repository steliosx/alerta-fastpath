"""Authenticated full /alerts pages, configured severity rankings and per-label probe controls."""
from collections import Counter
from contextlib import closing, contextmanager
from hashlib import sha256
from http.client import HTTPConnection
from itertools import permutations
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import sys
from time import monotonic, time
from urllib.parse import urlencode

import jwt
import psycopg2

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from pool_matrix import command,daemon,db_url,wait_ready

SOURCE='35767df59ecd38c1d57f2e48ee55a97773fe0cc8'
DEFAULT={'security':0,'critical':1,'major':2,'minor':3,'warning':4,'indeterminate':5,'informational':6,
         'normal':7,'ok':7,'cleared':7,'debug':8,'trace':9,'unknown':10}
CUSTOM=dict(DEFAULT,**{'page-now':-1,'page-peer':-1})
SCOPES={'admin':[],'east':['east'],'quiet':['quiet'],'both':['west','east','east'],'none':['absent'],
        'aliases':['aliases'],'ties':['ties'],'edge':['edge'],'before':['before'],'imports':['unranked']}
FORMS=('stock','narrow','lateral')
INDEX={
    'tenant':'CREATE INDEX lab_per_tenant ON alerts(customer,severity,last_receive_time DESC,id)',
    'global':'CREATE INDEX lab_global ON alerts(severity,last_receive_time DESC,id)',
    'open_customer':"CREATE INDEX lab_open_customer ON alerts(customer) WHERE status='open'",
    'open_tenant':"CREATE INDEX lab_open_tenant ON alerts(customer,severity,last_receive_time DESC,id) WHERE status='open'",
    'open_global':"CREATE INDEX lab_open_global ON alerts(severity,last_receive_time DESC,id) WHERE status='open'"}
SORT=[('sort-by','severity'),('sort-by','lastReceiveTime')]
AUD='desk-sort.invalid'
CASES=[('admin',1,10,False,False),('east',1,10,False,False),('quiet',1,10,False,False),('both',1,10,False,False),
       ('east',2,10,False,False),('admin',2,10,True,False),('east',2,50,True,True)]


def check(ok,msg):
    if not ok: raise ValueError(msg)


def query(uri,sql,args=None):
    with closing(psycopg2.connect(uri)) as c:
        c.autocommit=True
        with c.cursor() as q:
            q.execute(sql,args)
            return q.fetchall() if q.description else []


def one(uri,sql,args=None):
    return query(uri,sql,args)[0][0]


def bearer(secret,name):
    now=int(time())
    return 'Bearer '+jwt.encode(dict(sub='desk-'+name,typ='Bearer',iss='https://lab.invalid',
        preferred_username=name+'@example.invalid',aud=AUD,iat=now,nbf=now,exp=now+7200,
        customers=SCOPES[name],scope='read:alerts'),secret,algorithm='HS256')


@contextmanager
def cluster(rig,env):
    pg=Path(env['FASTPATH_PG_BINDIR'])
    command([pg/'initdb','--no-locale','-E','UTF8','-A','trust','-D',rig/'pg'],env,rig)
    flags=f"-h '' -k {rig} -p 17432 -c shared_buffers=128MB -c checkpoint_timeout=20min -c max_wal_size=4GB"
    command([pg/'pg_ctl','-D',rig/'pg','-l',rig/'pg.log','-w','-o',flags,'start'],env,rig)
    try:
        yield command([pg/'postgres','--version'],env,rig)
    finally:
        command([pg/'pg_ctl','-D',rig/'pg','-m','fast','-w','stop'],env,rig)


def http(port,token,mode,case,*,plan=False,alternate=False):
    role,page,size,only_open,wide=case
    params=list(SORT) if not alternate else [('sort-by','event')]
    params.extend([('page',page),('page-size',size)])
    if only_open: params.append(('status','open'))
    if wide: params.extend([('show-history','true'),('show-raw-data','true')])
    with closing(HTTPConnection('127.0.0.1',port,timeout=45)) as c:
        start=monotonic()
        c.request('GET','/alerts?'+urlencode(params),headers={'Authorization':token,'X-Lab-Form':mode,
                  'X-Lab-Plan':'yes' if plan else 'no','Accept-Encoding':'identity'})
        r=c.getresponse()
        raw=r.read(2**20+1)
        tl=round((monotonic()-start)*1000,3)
        check(len(raw)<=2**20,'HTTP result exceeded limit')
        return r.status,json.loads(raw),tl,int(r.getheader('X-Lab-Page-Us','0')),r.getheader('X-Lab-Form'),json.loads(r.getheader('X-Lab-Plans','[]'))


@contextmanager
def serve(rig,env,uri,ranks):
    conf=rig/'site.py'
    common="AUTH_REQUIRED=True\nALLOW_READONLY=False\nDATABASE_RAISE_ON_ERROR=True\nCUSTOMER_VIEWS=True\nDEBUG=False\n"
    conf.write_text(common+f"OAUTH2_CLIENT_ID={AUD!r}\nBASE_URL='https://desk.invalid/'\nADMIN_USERS=['lab-admin@example.invalid']\nFASTPATH_POOL_SIZE=2\nSEVERITY_MAP={ranks!r}\n")
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        sock.listen(32)
        port=sock.getsockname()[1]
        args=[rig/'venv/bin/gunicorn','--workers','1','--threads','2','--no-control-socket',
              '--bind',f'fd://{sock.fileno()}','urgency_worker:application()']
        procenv=dict(env,DATABASE_URL=uri,ALERTA_SVR_CONF_FILE=str(conf),QUALIFIED_VENV=str(rig/'venv'))
        with daemon(args,procenv,rig,rig/'api.log',(sock.fileno(),)) as proc:
            try:
                wait_ready(proc,lambda:http(port,bearer(env['SECRET_KEY'],'quiet'),'stock',('quiet',1,10,False,False))[0]==200)
            except Exception:
                print((rig/'api.log').read_text()[-4000:],file=sys.stderr)
                raise
            yield port


def seed(rig,env,*,upstream=False):
    catalog=db_url('postgres',rig)
    query(catalog,'CREATE DATABASE seed')
    uri=db_url('seed',rig)
    conf=rig/'seed.conf.py'
    conf.write_text("AUTH_REQUIRED=True\nALLOW_READONLY=False\nDATABASE_RAISE_ON_ERROR=True\nDEBUG=False\n")
    factory='from alerta.app import create_app; create_app()' if upstream else 'from alerta.fastpath import create_app; create_app()'
    command([rig/'venv/bin/python','-I','-c',factory],
            dict(env,DATABASE_URL=uri,ALERTA_SVR_CONF_FILE=str(conf)),rig)
    check(one(uri,"SELECT to_regclass('alerts') IS NOT NULL"),'Schema bootstrap failed')
    query(uri,"""INSERT INTO alerts(id,resource,event,environment,severity,correlate,status,service,"group",value,text,tags,attributes,
        origin,type,create_time,timeout,raw_data,customer,duplicate_count,repeat,previous_severity,trend_indication,receive_time,
        last_receive_id,last_receive_time,update_time,history)
        SELECT id,'host-'||i,'Capacity','Production',sev,'{}',CASE WHEN i%7=0 THEN 'closed' ELSE 'open' END,
            ARRAY['Network'],'Ops','1',repeat(md5(i::text),9),ARRAY['desk'],
            jsonb_build_object('asset',i,'site','edge'),'fixture','exceptionAlert',t,3600,jsonb_build_object('fixture',i),
            owner,0,false,'normal','noChange',t,id,t,t,ARRAY[ROW(id,'Capacity',sev,'open','1','initial','severity',
                        timestamp '2019-01-01','fixture',3600)::history]
        FROM (SELECT i,md5('fp-order'||i)::uuid::text AS id,
            CASE WHEN i%223=0 THEN 'page-now' WHEN i%199=0 THEN 'page-peer' WHEN i%79=0 THEN 'unmapped-import'
             ELSE (ARRAY['critical','major','minor','warning','informational','normal','ok','cleared','debug','trace'])[1+i%10] END AS sev,
            CASE WHEN i%109=0 THEN 'quiet' WHEN i%17=0 THEN NULL WHEN i%4=0 THEN 'west' ELSE 'east' END AS owner,
            CASE WHEN i%499=0 THEN NULL WHEN i%509=0 THEN timestamp '2099-01-01'
                 ELSE timestamp '2020-01-01'+i*interval '1 second' END AS t FROM generate_series(1,100000)i) f""")
    for owner in ('ties','aliases','unranked','edge','before'):
        query(uri,"""INSERT INTO alerts(id,resource,event,environment,severity,correlate,status,service,"group",value,text,tags,attributes,
           origin,type,create_time,timeout,raw_data,customer,duplicate_count,repeat,previous_severity,trend_indication,receive_time,
           last_receive_id,last_receive_time,update_time,history)
           SELECT %(owner)s||i,%(owner)s||i,'Imported','Production',CASE WHEN %(owner)s='unranked' THEN 'unmapped-import'
                     ELSE (ARRAY['normal','ok','cleared'])[1+i%%3] END,'{}','open',ARRAY['Lab'],'Ops','1','data','{}','{}',
                     'fixture','exceptionAlert',t,3600,'{}',%(owner)s,0,false,'normal','noChange',t,%(owner)s||i,t,t,'{}'
           FROM (SELECT i,CASE WHEN %(owner)s='ties' THEN timestamp '2021-01-01'
                         ELSE timestamp '2021-01-01'+(CASE WHEN %(owner)s='edge' AND i=18 THEN 17
                          WHEN %(owner)s='before' AND i=27 THEN 26 ELSE i END)*interval '1 second' END t FROM generate_series(1,27)i) x""",{'owner':owner})
    query(uri,'VACUUM ANALYZE alerts')


def oracle(uri,ranks,case):
    role,page,size,only_open,wide=case
    filters=["last_receive_time<=timestamp '2090-01-01'"]
    args={'labels':list(ranks),'codes':list(ranks.values())}
    if SCOPES[role]:
        filters.append('customer=ANY(%(customers)s)')
        args['customers']=SCOPES[role]
    if only_open: filters.append("status='open'")
    where=' AND '.join(filters)
    counts=query(uri,'SELECT severity,status,count(*) FROM alerts WHERE '+where+' GROUP BY 1,2',args)
    ranked=query(uri,"""SELECT id,l.code,last_receive_time FROM alerts JOIN
        unnest(%(labels)s::text[],%(codes)s::bigint[]) l(label,code) ON alerts.severity=l.label
        WHERE """+where+' ORDER BY l.code,last_receive_time DESC,id LIMIT '+str(page*size+1),args)
    sev,st=Counter(),Counter()
    for s,t,num in counts: sev[s]+=num;st[t]+=num
    return dict(counts=[dict(sev),dict(st)],ids=[row[0] for row in ranked[(page-1)*size:page*size]],
                rank_time=[(row[1],row[2]) for row in ranked[(page-1)*size:page*size]])


def validate(answer,case,truth,form,*,tied=False):
    role,page,size,only_open,wide=case
    code,d,ms,page_us,path,plan=answer
    check(code==200,f'Unexpected response {code} on {role}/{form}')
    rows=d['alerts']
    actual=[a['id'] for a in rows]
    check((d['severityCounts'],d['statusCounts'])==tuple(truth['counts']) and
          d['total']==(sum(truth['counts'][0].values()) if rows else 0),'Stock totals or scope changed')
    check(path==(form+'-tie-fallback' if tied and form!='stock' else form),f'Unexpected {path} on {role}/{form}')
    if tied:
        check(len(actual)==len(truth['ids']) and len(set(actual))==len(actual) and all(a['customer']==role for a in rows),'Tied membership')
    else:
        check(actual==truth['ids'],'Eligibility or rank order changed on '+role)
    check(all((not SCOPES[role] or row['customer'] in SCOPES[role]) and (not only_open or row['status']=='open') for row in rows),'Scope/filter')
    if rows:
        check(all(('history' in row and 'rawData' in row and 'attributes' in row and 'correlate' in row) for row in rows),'Incomplete alert projection')
        if wide:
            check(all(row['history'] and row['rawData'] for row in rows),'Full payload missing')
    else:
        # The shipped empty-page lastTime is the per-request current clock.
        check(d['lastTime'] and d['message']=='not found','Empty form')
        d=dict(d,lastTime='<current query-time>')
    return sha256(json.dumps(d,sort_keys=True,separators=(',',':')).encode()).hexdigest(),ms,page_us,plan


def case_name(case):
    r,p,k,op,wide=case
    return f'{r}/p{p}/k{k}'+('/open' if op else '')+('/wide' if wide else '')


def layout(rig,uri,ddl):
    entries={}
    for k in ddl:
        start=monotonic()
        query(uri,INDEX[k])
        elapsed=monotonic()-start
        name={'tenant':'lab_per_tenant','global':'lab_global','open_tenant':'lab_open_tenant','open_global':'lab_open_global','open_customer':'lab_open_customer'}[k]
        entries[k]={'build_ms':round(elapsed*1000,2),'bytes':one(uri,'SELECT pg_relation_size(%s)',(name,))}
    query(uri,'ANALYZE alerts')
    return entries


def write_cost(uri, switch_status=False):
    query(uri,'CHECKPOINT')
    sql_counters="SELECT n_tup_upd,n_tup_hot_upd FROM pg_stat_user_tables WHERE relname='alerts'"
    old=query(uri,sql_counters)[0]
    begin=one(uri,'SELECT pg_current_wal_insert_lsn()')
    start=monotonic()
    change="""status=CASE WHEN status='open' THEN 'closed' ELSE 'open' END""" if switch_status else """
        last_receive_time=last_receive_time+interval '0.001 second',
        severity=CASE WHEN severity='normal' THEN 'ok' WHEN severity='ok' THEN 'cleared' ELSE severity END"""
    rows=query(uri,'UPDATE alerts SET '+change+"""
        WHERE resource ~ '^host-[0-9]+$' AND substring(resource FROM 'host-(.*)')::int%83=0 RETURNING id""")
    elapsed=round(1000*(monotonic()-start),3)
    written=one(uri,'SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)::bigint',(begin,))
    new=query(uri,sql_counters)[0]
    check(new[0]-old[0]==len(rows),'Physical update counter differed from returned IDs')
    return dict(rows=len(rows),elapsed_ms=elapsed,wal_bytes=written,hot_updates=new[1]-old[1])


def main(rig,source):
    check(source==SOURCE,'Source differs')
    env=dict(os.environ,SECRET_KEY=secrets.token_hex(32))
    tokens={r:bearer(env['SECRET_KEY'],r) for r in SCOPES}
    shutil.copyfile(HERE/'worker.py',rig/'urgency_worker.py')
    catalog=db_url('postgres',rig)
    data=[]
    observed={}
    with cluster(rig,env) as pg:
        seed(rig,env)
        cases=[('admin',1,10,True,False),('east',1,10,True,False),('both',1,10,True,False),
               ('quiet',1,10,True,False),('east',2,50,True,True),('east',1,10,False,False)]
        seed_uri=db_url('seed',rig)
        query(seed_uri,"""UPDATE alerts SET status=CASE WHEN substring(resource FROM 'host-(.*)')::int%997=0 THEN 'open'
                  ELSE 'closed' END WHERE resource LIKE 'host-%'""")
        query(seed_uri,'VACUUM ANALYZE alerts')
        truths={c:oracle(seed_uri,CUSTOM,c) for c in cases}
        for ddl in ((),('open_customer',),('open_tenant',),('open_tenant','open_global')):
            query(catalog,'CREATE DATABASE sort_lab TEMPLATE seed STRATEGY FILE_COPY')
            uri=db_url('sort_lab',rig)
            indexes=layout(rig,uri,ddl)
            dirty=one(uri,"""WITH changed AS (UPDATE alerts SET duplicate_count=duplicate_count+1
                    WHERE substring(resource FROM 'host-(.*)')::int%13=0 RETURNING 1) SELECT count(*) FROM changed""")
            query(uri,'ANALYZE alerts')
            item={'indexes':indexes,'cases':{},'qualification':{},'recently_changed':dirty}
            with serve(rig,env,uri,CUSTOM) as port:
                for role in ('aliases','ties','edge','before','imports','none'):
                    for page in ((1,2) if role in ('ties','aliases','edge','before') else (1,)):
                        case=(role,page,10,False,False)
                        truth=oracle(uri,CUSTOM,case)
                        hashes=[validate(http(port,tokens[role],f,case),case,truth,f,tied=role in ('ties','edge') or (role=='before' and page==1))[0] for f in FORMS]
                        check(len(set(hashes))==1,'Original full response disagrees after fallback')
                        item['qualification'][case_name(case)]=hashes[0]
                for i,case in enumerate(cases):
                    name=case_name(case)
                    truth=truths[case]
                    case_result={f:dict(http_ms=[],page_us=[]) for f in FORMS}
                    for j,order in enumerate(permutations(FORMS)):
                        for f in order:
                            digest,ms,us,_=validate(http(port,tokens[case[0]],f,case),case,truth,f)
                            check(observed.setdefault(name,digest)==digest,'Complete response changed across methods or layouts')
                            case_result[f]['http_ms'].append(ms)
                            case_result[f]['page_us'].append(us)
                    for f in FORMS:
                        _,_,_,plan=validate(http(port,tokens[case[0]],f,case,plan=True),case,truth,f)
                        check(len(plan)==1,'Expected one page-selection plan')
                        case_result[f]['plan']=plan[0]
                    item['cases'][name]=case_result
                check(http(port,'','stock',CASES[0])[0]==401,'Anonymous access')
                check(http(port,tokens['east'],'lateral',CASES[1],alternate=True)[4]=='stock','Alternate sort did not fall back')
            # In the stock site model, custom high-priority labels become unranked.
            if 'open_tenant' in ddl:
                with serve(rig,env,uri,{}) as port:
                    case=cases[-1]
                    ref=oracle(uri,DEFAULT,case)
                    check(ref['ids']!=truths[case]['ids'],'Model change did not change oracle')
                    hashes=[validate(http(port,tokens[case[0]],f,case),case,ref,f)[0] for f in FORMS]
                    check(len(set(hashes))==1,'Changed site rank map disagreement')
                    item['qualification']['default-model']=hashes[0]
            item['write_control']=write_cost(uri)
            item['membership_writes']=write_cost(uri,switch_status=True)
            item['open_after_burst']=one(uri,"SELECT count(*) FROM alerts WHERE status='open'")
            item['after_burst_http']={}
            query(uri,'ANALYZE alerts')
            with serve(rig,env,uri,CUSTOM) as port:
                for case in cases[:3]:
                    role=case[0]
                    ref=oracle(uri,CUSTOM,case)
                    times=[]
                    for _ in range(10):
                        _,ms,us,_=validate(http(port,tokens[role],'stock',case),case,ref,'stock')
                        times.append([ms,us])
                    item['after_burst_http'][role]=times
            query(catalog,'DROP DATABASE sort_lab')
            data.append(item)
            print('Qualified layout',ddl,file=sys.stderr,flush=True)
    return {'source':source,'harness':command(['git','rev-parse','HEAD'],env,HERE),'postgres':pg,
            'wheel_sha256':sha256(next((rig/'wheels').glob('*.whl')).read_bytes()).hexdigest(),
            'cpus':len(os.sched_getaffinity(0)),'seed_alerts':100135,'configured_ranks':CUSTOM,
            'full_response_digests':observed,'layouts':data}


if __name__=='__main__':
    print(json.dumps(main(Path(sys.argv[1]),sys.argv[2]),separators=(',',':')))
