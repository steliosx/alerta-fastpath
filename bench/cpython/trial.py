"""Matched installed interpreters with scoped full detail, duplicate ingest, ACK and active site hooks."""
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import sys
import time
from uuid import NAMESPACE_DNS, uuid5

import psycopg2

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from pool_matrix import command, daemon, db_url, wait_ready
sys.path.insert(0,str(HERE))
from site_contract import check_trace, ledger, WEST, EAST

ARMS=('312','314')
SIZES={'shallow':1,'deep':99}
ROWS=100000
PAIRS=12


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def ident(name):
    return str(uuid5(NAMESPACE_DNS,'fastpath-runtime.test/'+name))


def api(port,key,method,path,step,body=None):
    headers={'Authorization':'Key '+key,'Accept-Encoding':'identity','X-Trial-Step':step,'Content-Type':'application/json'}
    with closing(HTTPConnection('127.0.0.1',port,timeout=20)) as c:
        before=time.perf_counter_ns()
        c.request(method,path,body=json.dumps(body) if body else None,headers=headers)
        r=c.getresponse()
        raw=r.read(2**20)
        if len(raw)>=2**20:
            raise ValueError('Response exceeded fixture limit')
        wall=(time.perf_counter_ns()-before)/1e6
        return r.status,raw,dict(wall_ms=round(wall,5),worker_cpu_ms=float(r.getheader('Server-Timing').split('dur=')[1]),bytes=len(raw))


def execute(rig,db,sql,params=()):
    with closing(psycopg2.connect(db_url(db,rig))) as conn:
        conn.autocommit=True
        with conn.cursor() as c:
            c.execute(sql,params)
            return c.fetchall() if c.description else []


@contextmanager
def cluster(rig,env):
    pg=Path(env['FASTPATH_PG_BINDIR'])
    command([pg/'initdb','--no-locale','-E','UTF8','-A','trust','-D',rig/'pg'],env,rig)
    command([pg/'pg_ctl','-D',rig/'pg','-l',rig/'pg.log','-w','-o',f"-h '' -k {rig} -p 17432 -c shared_buffers=64MB",'start'],env,rig)
    try:
        yield command([pg/'postgres','--version'],env,rig)
    finally:
        command([pg/'pg_ctl','-D',rig/'pg','-m','fast','-w','stop'],env,rig)


@contextmanager
def serve(rig,env,arm,name,key):
    proc_env=dict(env,DATABASE_URL=db_url(name,rig),SITE_TRACE=str(rig/(name+'.jsonl')))
    with socket.socket() as listener:
        listener.bind(('127.0.0.1',0))
        listener.listen(16)
        port=listener.getsockname()[1]
        commandline=[rig/arm/'venv/bin/gunicorn','--workers','1','--threads','1','--bind',f'fd://{listener.fileno()}','runtime_worker:application()']
        with daemon(commandline,proc_env,rig,rig/(name+'.log'),(listener.fileno(),)) as worker:
            wait_ready(worker,lambda:api(port,key,'GET','/alerts/count','ready')[0]==200)
            yield port


def seed(rig,env):
    execute(rig,'postgres','CREATE DATABASE seed')
    keys={}
    for who,tenant in [(WEST,'west'),(EAST,'east')]:
        keys[tenant]=command([rig/'312/venv/bin/alertad','key','--force','--username',who,'--customer',tenant,
            '--scope','read:alerts','--scope','write:alerts','--duration','3600'],dict(env,DATABASE_URL=db_url('seed',rig)),rig)
    check(all(len(v)==40 for v in keys.values()),'Scoped key bootstrap')
    execute(rig,'seed',"""INSERT INTO alerts(id,resource,event,environment,severity,status,customer,last_receive_time)
            SELECT md5('background'||i)::uuid::text,'bg-'||i,'Other','Testing','normal','closed','background',timestamp '2020-01-01'
            FROM generate_series(1,%s) i""",(ROWS,))
    for shape,depth in SIZES.items():
        for i in range(PAIRS+1):
            label=f'case-{shape}-{i}'
            for tenant in ('east','west'):
                target=ident(tenant+'/'+label)
                execute(rig,'seed',"""INSERT INTO alerts(id,resource,event,environment,severity,status,correlate,service,
                    "group",value,text,tags,attributes,origin,type,create_time,timeout,duplicate_count,repeat,
                    previous_severity,trend_indication,receive_time,last_receive_id,last_receive_time,update_time,history,customer)
                    VALUES (%(id)s,%(label)s,'Capacity','Production','major','open','{}',ARRAY['Desk'],'Ops','1','Alert',
                    ARRAY['desk'],'{"initial":"yes"}'::jsonb,'synthetic-site','exceptionAlert','2026-01-01',3600,0,false,
                    'normal','noChange','2026-01-01',%(id)s,'2026-01-01',NULL,ARRAY(SELECT ROW(md5(%(id)s||i),'Capacity',
                    'major','open','1',CASE WHEN %(depth)s=1 THEN 'short' ELSE 'host, path "a" '||
                    (SELECT string_agg(md5(%(id)s||i::text||'/'||j),'') FROM generate_series(1,64) j) END,
                    'status',timestamp '2026-01-01' - i*interval '1 second','fixture',3600)::history
                    FROM generate_series(1,%(depth)s)i ORDER BY i),%(tenant)s)""",dict(id=target,label=label,depth=depth,tenant=tenant))
    execute(rig,'seed','VACUUM ANALYZE alerts')
    return keys


def sample(rig,env,keys,order,round_):
    names={a:'sample'+a+str(round_) for a in ARMS}
    result={shape:{a:{k:[] for k in ('detail','duplicate','ack')} for a in ARMS} for shape in SIZES}
    digests={}
    for name in names.values():
        execute(rig,'postgres',f'CREATE DATABASE {name} TEMPLATE seed STRATEGY FILE_COPY')
    with ExitStack() as running:
        ports={a:running.enter_context(serve(rig,env,a,names[a],keys['west'])) for a in order}
        for shape in SIZES:
            read_id=ident('west/case-'+shape+'-0')
            rawsha=None
            for i in range(64):
                visit=order if i%2==0 else tuple(reversed(order))
                for a in visit:
                    code,raw,t=api(ports[a],keys['west'],'GET','/alert/'+read_id,'detail')
                    alert=json.loads(raw)['alert']
                    check(code==200 and alert['id']==read_id and alert['customer']=='west' and len(alert['history'])==SIZES[shape],'Full detail scope or ordered history size')
                    actual=sha256(raw).hexdigest()
                    check(rawsha in (None,actual),'Full HTTP bytes differ between interpreters')
                    rawsha=actual
                    if i>=4:
                        result[shape][a]['detail'].append(t)
            digests[shape]=rawsha
            for i in range(1,PAIRS+1):
                label=f'case-{shape}-{i}';target=ident('west/'+label);receipt=ident('receipt/'+label)
                packet=dict(id=receipt,resource=label,event='Capacity',environment='Production',origin='synthetic-site',
                            service=['Desk'],severity='major',tags=['desk'],attributes={'initial':'yes'},text='sender')
                visit=order if i%2 else tuple(reversed(order))
                final=None
                for a in visit:
                    path='/alert/'+target
                    dupe=shape+'-dupe-'+str(i);action=shape+'-ack-'+str(i)
                    code,raw,t=api(ports[a],keys['west'],'POST','/alert',dupe,packet)
                    alert=json.loads(raw)['alert']
                    check(code==201 and (alert['id'],alert['customer'],alert['duplicateCount'],alert['lastReceiveId'])==(target,'west',1,receipt),'Duplicate receipt or scope')
                    result[shape][a]['duplicate'].append(t)
                    code,_,t=api(ports[a],keys['west'],'PUT',path+'/action',action,{'action':'ack','text':'desk'})
                    check(code==200,'ACK rejected')
                    result[shape][a]['ack'].append(t)
                    state=ledger(db_url(names[a],rig),target)
                    check(state['status']=='ack' and state['receipt']==receipt and state['duplicates']==1 and
                          state['attributes']['siteGroup']=='night-desk' and state['attributes']['siteReceipt']==receipt and
                          [h for h in state['history'] if h[0]=='ack']==[['ack','ack','desk/enrich/check/enrich/check',WEST]],'Committed state, actor or plugin metadata')
                    check(final in (None,state),'Ordered database effects differ')
                    final=state
                    check(api(ports[a],keys['east'],'GET',path,'denied')[0]==404,'Wrong tenant read')
            for a in ARMS:
                check(execute(rig,names[a],"SELECT count(*) FROM alerts WHERE customer='east' AND (duplicate_count<>0 OR status<>'open')")==[(0,)],'Other tenant changed')
        traces={a:[json.loads(s) for s in (rig/(name+'.jsonl')).read_text().splitlines()] for a,name in names.items()}
        for a in ARMS:
            for shape in SIZES:
                for i in range(1,PAIRS+1):
                    target=ident(f'west/case-{shape}-{i}')
                    check_trace(traces[a],f'{shape}-dupe-{i}',['pre_receive','post_receive'],'alert-received',WEST,'west',target,'open')
                    check_trace(traces[a],f'{shape}-ack-{i}',['take_action','status_change','post_action'],'alert-actioned',WEST,'west',target,'ack')
        check(traces['312']==traces['314'],'Ordered site hooks and audit traces differ')
    return {'arm_order':list(order),'samples':result,'full_detail_sha256':digests,'trace_events':len(traces['312'])}


def main(rig,source):
    shutil.copyfile(HERE/'worker.py',rig/'runtime_worker.py')
    conf=rig/'synthetic-config.py'
    conf.write_text("AUTH_REQUIRED=True\nALLOW_READONLY=False\nDATABASE_RAISE_ON_ERROR=True\nDEBUG=False\n"
        "CUSTOMER_VIEWS=True\nSIGNUP_ENABLED=False\nADMIN_USERS=['west@example.invalid','east@example.invalid']\n"
        "ALLOWED_ENVIRONMENTS=['Production']\nPLUGINS=['site_enrich','site_check']\nPLUGINS_RAISE_ON_ERROR=True\n"
        "AUDIT_TRAIL=[]\nSITE_LABEL='night-desk'\nSITE_AUDIT=True\nFASTPATH_POOL_SIZE=2\nBASE_URL='https://fixture.invalid/'\n")
    env=dict(os.environ,ALERTA_SVR_CONF_FILE=str(conf),SECRET_KEY=secrets.token_hex(32))
    qualification={a:json.loads((rig/a/'contract.json').read_text()) for a in ARMS}
    check(qualification['312']['result']==qualification['314']['result'],'Dedicated site qualifications differed')
    check(qualification['312']['wheels'][1]==qualification['314']['wheels'][1],'Shared site wheel differs')
    with cluster(rig,env) as pg:
        keys=seed(rig,env)
        rounds=[sample(rig,env,keys,order,i) for i,order in enumerate((ARMS,ARMS[::-1]))]
    return dict(source=source,harness=command(['git','rev-parse','HEAD'],env,HERE),postgres=pg,background=ROWS,
        environments={a:json.loads((rig/a/'environment.json').read_text()) for a in ARMS},
        wheels={a:qualification[a]['wheels'] for a in ARMS},site_qualification=qualification['312']['result'],rounds=rounds)


if __name__=='__main__':
    print(json.dumps(main(Path(sys.argv[1]),sys.argv[2]),separators=(',',':')))
