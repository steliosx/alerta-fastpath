"""Qualified live count reads, app receipts and counter contention on private physical clones."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, closing
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import sys
from threading import Barrier, Event
from time import monotonic, sleep, time

import jwt
import psycopg2

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from pool_matrix import command, daemon, db_url, wait_ready

ARMS=(0,1,16)
SCOPES={'admin':[], 'east':['east'], 'both':['east','west','east'], 'missing':['absent']}
PROFILE={'veeam':{'fields':{'resource':'object.name','event':'alarm','severity':'state'},
                  'severities':{'Error':'major','OK':'normal'},'service':'Backup'}}
AUD='buckets.test.invalid'
SOURCE='35767df59ecd38c1d57f2e48ee55a97773fe0cc8'
TUPLES='SELECT customer,severity,status,count(*)::bigint AS n FROM public.alerts GROUP BY 1,2,3'
BUCKETS='SELECT (key).customer,(key).severity,(key).status,SUM(n)::bigint FROM lab_count.totals WHERE n>0 GROUP BY 1,2,3'
DIFFERENCE=f'WITH a AS ({TUPLES}),b AS ({BUCKETS}) SELECT (EXISTS(TABLE a EXCEPT ALL TABLE b) OR EXISTS(TABLE b EXCEPT ALL TABLE a))'


def check(value, label):
    if not value:
        raise ValueError(label)


def connect(uri,name='lab-control'):
    c=psycopg2.connect(uri,application_name=name)
    c.autocommit=True
    return c


def query(uri,sql,args=None):
    with closing(connect(uri)) as c, c.cursor() as q:
        q.execute(sql,args)
        return q.fetchall() if q.description else []


def one(uri,sql,args=None):
    return query(uri,sql,args)[0][0]


def lsn(uri):
    return one(uri,'SELECT pg_current_wal_insert_lsn()')


def wal(uri,start):
    return one(uri,'SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)::bigint',(start,))


def install(uri,shards):
    if not shards:
        return {'ms':0,'wal_bytes':0,'bucket_count':0,'storage_bytes':0}
    check(shards in (1,16),'Unexpected shard count')
    start=lsn(uri)
    with closing(connect(uri)) as c:
        c.autocommit=False
        with c.cursor() as q:
            when=monotonic()
            q.execute((HERE/'install.sql').read_text().replace('SHARD_MASK',str(shards-1)))
            c.commit()
            elapsed=monotonic()-when
    return {'ms':round(elapsed*1000,3),'wal_bytes':wal(uri,start),'bucket_count':one(uri,'SELECT count(*) FROM lab_count.totals'),
            'storage_bytes':one(uri,"SELECT pg_total_relation_size('lab_count.totals')")}


def bearer(secret,role):
    now=int(time())
    return 'Bearer '+jwt.encode(dict(sub='operator-'+role,typ='Bearer',iss='https://lab.invalid',aud=AUD,
        preferred_username=role+'@example.invalid',iat=now,nbf=now,exp=now+7200,
        customers=SCOPES[role],scope='read:alerts'),secret,algorithm='HS256')


def http(port,auth,path,packet=None):
    with closing(HTTPConnection('127.0.0.1',port,timeout=20)) as c:
        start=monotonic()
        c.request('POST' if packet is not None else 'GET',path,body=json.dumps(packet) if packet is not None else None,
                  headers={'Authorization':auth,'Content-Type':'application/json','Accept-Encoding':'identity'})
        r=c.getresponse()
        body=r.read(65537)
        elapsed=round((monotonic()-start)*1000,3)
        check(len(body)<=65536,'Oversized HTTP body')
        doc=json.loads(body) if body else {}
        return r.status,doc,elapsed,r.getheader('X-Lab-Count')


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


@contextmanager
def serve(rig,env,uri,shards):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        sock.listen(64)
        port=sock.getsockname()[1]
        logfile=rig/'api.log'
        args=[rig/'venv/bin/gunicorn','--workers','2','--threads','4','--no-control-socket',
              '--bind',f'fd://{sock.fileno()}','count_worker:application()']
        procenv=dict(env,DATABASE_URL=uri,LAB_BUCKETS=str(shards),QUALIFIED_VENV=str(rig/'venv'))
        with daemon(args,procenv,rig,logfile,(sock.fileno(),)) as proc:
            try:
                wait_ready(proc,lambda:http(port,bearer(env['SECRET_KEY'],'missing'),'/alerts/count')[0]==200)
            except Exception:
                print(logfile.read_text()[-4000:],file=sys.stderr)
                raise
            yield port


def seed(rig,env):
    query(db_url('postgres',rig),'CREATE DATABASE bucket_seed')
    uri=db_url('bucket_seed',rig)
    key=command([rig/'venv/bin/alertad','key','--force','--username','sender@example.invalid','--customer','east',
                 '--scope','write:webhooks','--scope','read:alerts','--duration','7200'],dict(env,DATABASE_URL=uri),rig)
    check(len(key)==40,'Sender key bootstrap')
    query(uri,"""INSERT INTO alerts(id,resource,event,environment,customer,severity,status,last_receive_time)
        SELECT md5('parent-'||i)::uuid::text,'host-'||i,'Capacity','Production',
        CASE WHEN i%17=0 THEN NULL WHEN i%5=0 THEN 'west' ELSE 'east' END,
        (ARRAY['major','normal','critical','minor'])[1+i%4],(ARRAY['open','closed','ack'])[1+i%3],
        timestamp '2020-01-01'+i*interval '1 second' FROM generate_series(1,100000)i""")
    query(uri,"""INSERT INTO alerts(id,resource,event,environment,customer,severity,status,last_receive_time)
        SELECT 'm'||i,'m'||i,'capacity','Production','east','major',CASE WHEN i%2=0 THEN 'open' ELSE 'ack' END,
            timestamp '2020-01-01' FROM generate_series(0,35)i""")
    query(uri,'CREATE INDEX lab_covering ON alerts(customer,status,severity) INCLUDE(last_receive_time)')
    query(uri,'ALTER TABLE alerts SET (autovacuum_enabled=false)')
    query(uri,'VACUUM ANALYZE alerts')
    query(uri,"""UPDATE alerts SET status=CASE WHEN status='open' THEN 'ack' ELSE 'open' END
                 WHERE substring(resource FROM 'host-(.*)')::int%13=0""")
    query(uri,'ANALYZE alerts')
    return 'Key '+key


def roles_truth(uri):
    allrows=query(uri,TUPLES)
    expected={}
    for role,scope in SCOPES.items():
        severity,status={},{}
        for owner,sev,st,num in allrows:
            if scope and owner not in scope:
                continue
            severity[sev]=severity.get(sev,0)+num
            status[st]=status.get(st,0)+num
        expected[role]=(severity,status)
    return expected


def verify_http(port,uri,tokens,shards):
    expected=roles_truth(uri)
    for role,(severity,status) in expected.items():
        code,doc,_,path=http(port,tokens[role],'/alerts/count')
        check(code==200 and path==('bucket' if shards else 'original') and doc['total']==sum(severity.values()) and
              doc['severityCounts']==severity and doc['statusCounts']==status,'Fresh exact HTTP groups for '+role)
    code,doc,_,path=http(port,tokens['east'],'/alerts/count?to-date=2000-01-01T00:00:00.000Z')
    check(code==200 and doc['total']==0 and path=='original','Explicit dates need the original aggregate')
    code,doc,_,path=http(port,tokens['east'],'/alerts/count?status=ack')
    check(code==200 and doc['total']==expected['east'][1]['ack'] and path=='original','Status filter fallback')
    check(http(port,'','/alerts/count')[0]==401,'Anonymous counts')


def equal(uri):
    check(not one(uri,DIFFERENCE),'Counted rows differ from direct rows in the same database snapshot')


def qualified(rig,env,tokens,shards,number):
    uri=db_url(f'bucket_lab_{number}',rig)
    with serve(rig,env,uri,shards) as port:
        verify_http(port,uri,tokens,shards)
        if shards:
            equal(uri)
        races=flips_equality(uri,shards)
        with closing(connect(uri)) as c:
            c.autocommit=False
            with c.cursor() as q:
                def same():
                    if shards:
                        q.execute(DIFFERENCE)
                        check(not q.fetchone()[0],'Transactional equality')
                q.execute("""INSERT INTO alerts(id,resource,event,customer,status,severity)
                          VALUES ('null-test','case-null','test',NULL,NULL,NULL),
                          ('empty-test','case-empty','test','','',''),('text-null-test','case-text','test','null','null','null')""")
                same()
                q.execute("UPDATE alerts SET id='changed-id',customer='east',severity='major',status='open' WHERE id='null-test'")
                same()
                q.execute("UPDATE alerts SET customer=NULL,status=NULL,severity=NULL WHERE id='empty-test'")
                same()
                q.execute("DELETE FROM alerts WHERE id='changed-id'")
                same()
                c.rollback()
                same()
                q.execute('TRUNCATE alerts')
                same()
                c.rollback()
                same()
        # Mixed SQL NULL and text labels cannot be sorted as JSON dictionary keys
        # by the shipped provider. Confirm identical observable failure, then clean up.
        query(uri,"INSERT INTO alerts(id,resource,event,customer,status,severity) VALUES ('mixed-null','case','Test','east',NULL,NULL)")
        check(http(port,tokens['east'],'/alerts/count')[0]==500,'Legacy mixed-null serialization changed')
        if shards: equal(uri)
        query(uri,"DELETE FROM alerts WHERE id='mixed-null'")
        verify_http(port,uri,tokens,shards)
        query(uri,'TRUNCATE alerts')
        if shards: equal(uri)
        check(http(port,tokens['admin'],'/alerts/count')[1]['total']==0,'Committed truncate output')
    return {'fresh_http_scopes':list(SCOPES),'mixed_null_and_text_http':500,'truncate_committed':True,
            'typed_null_empty_string_literal_null':bool(shards),'rolled_back_changes':True,'paired_flips_oracle':races}


def receipts(port,key,route,client,group,pos,*,steady=False):
    name=f'{route}-c{client}-g{group}' if not steady else f'pure-{route}-{client}'
    recovered=pos==5 and not steady
    if route=='zabbix':
        payload={'host':name,'trigger_id':'7','event_id':str(1000+group*8+pos),'event_value':int(not recovered),'event_nseverity':5}
        path='/webhooks/zabbix'
    else:
        payload={'object':{'name':name},'alarm':'Backup','state':'OK' if recovered else 'Error'}
        path='/webhooks/generic/veeam'
    code,doc,elapsed,_=http(port,key,path,payload)
    check(code==201 and doc['status']=='ok' and doc['id']==doc['alert']['id'],'Authenticated receive '+route+' '+str(code))
    a=doc['alert']
    expected='normal' if recovered else ('critical' if route=='zabbix' else 'major')
    check(a['customer']=='east' and a['resource']==name and a['severity']==expected,'Receiver payload')
    return a,elapsed


def mutation(q,c,client,i,hold):
    start=monotonic()
    after=('open' if (client+i)%2 else 'ack')
    target='m'+str(client)
    owner='west' if i%8==3 and not hold else 'east'
    q.execute('UPDATE alerts SET status=%s,customer=%s WHERE id=%s',(after,owner,target))
    check(q.rowcount==1,'Distinct mutation parent')
    if hold:
        q.execute('SELECT pg_sleep(%s)',(hold,))
    c.commit()
    return round((monotonic()-start)*1000,3)


def observe(uri,stop,gate,same_check):
    seen=[]
    last_audit=0
    audits=0
    with closing(connect(uri,'observer')) as c,c.cursor() as q:
        gate.wait()
        while not stop.is_set():
            q.execute("""SELECT application_name,coalesce(wait_event,'') FROM pg_stat_activity
                WHERE datname=current_database() AND wait_event_type='Lock'""")
            waits=list(q)
            seen.append([sum(name.startswith('mutation') for name,_ in waits),len(waits),
                         sum(event=='transactionid' for _,event in waits)])
            if same_check and monotonic()-last_audit>=.7:
                q.execute(DIFFERENCE)
                check(not q.fetchone()[0],'Observer saw incorrect counts')
                last_audit=monotonic()
                audits+=1
            stop.wait(.01)
    return {'samples':len(seen),'samples_with_lock':sum(int(r[1]>0) for r in seen),'mutation_waiter_samples':sum(r[0] for r in seen),
            'transactionid_waiter_samples':sum(r[2] for r in seen),'max_waiters':max(r[1] for r in seen),'audits':audits}


def traffic(uri,port,key,tokens,shards,mode):
    stress=mode=='hot_counters'
    nwriters=12 if stress else 4
    senders=0 if stress else 4
    nloops=96 if stress else 512
    stop=Event()
    gate=Event()
    start_barrier=Barrier(nwriters+senders+1)
    def mutate(j):
        with closing(connect(uri,'mutation-'+str(j))) as c,c.cursor() as q:
            c.autocommit=False
            start_barrier.wait(timeout=15)
            gate.wait()
            stamps=[]
            origin=monotonic()
            for i in range(nloops):
                if not stress:
                    sleep(max(0,origin+.012*i-monotonic()))
                stamps.append(mutation(q,c,j,i,.002 if stress else 0))
            return stamps
    def sender(j):
        start_barrier.wait(timeout=15)
        gate.wait()
        route='generic' if j%2 else 'zabbix'
        stamps=[]
        last={}
        received=set()
        for i in range(512):
            group,pos=divmod(i,8)
            a,t=receipts(port,key,route,j,group,pos)
            received.add(a['lastReceiveId'])
            parent=a['id']
            if group in last:
                check(parent==last[group][0],'Changed parent during a receiver transition')
            last[group]=(parent,a['lastReceiveId'],a['customer'],a['status'],a['severity'],a['duplicateCount'])
            stamps.append(t)
        check(len(received)==len(stamps),'Unique receipts')
        return stamps,last,received,monotonic()
    def desk(role):
        gate.wait()
        ms=[]
        begin=monotonic()
        index=0
        while not stop.is_set() or not ms:
            code,d,t,used=http(port,tokens[role],'/alerts/count')
            check(code==200 and used==('bucket' if shards else 'original') and
                  sum(d['severityCounts'].values())==d['total']==sum(d['statusCounts'].values()),'Concurrent count form')
            if role=='missing':
                check(d['total']==0,'Missing tenant scope returned rows')
            ms.append(t)
            index+=1
            stop.wait(max(0,begin+.1*index-monotonic()))
        return ms
    if shards: equal(uri)
    verify_http(port,uri,tokens,shards)
    query(uri,'CHECKPOINT')
    initial=lsn(uri)
    dead=one(uri,'SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()')
    with ThreadPoolExecutor(max_workers=nwriters+senders+len(tokens)+1) as pool:
        observer=pool.submit(observe,uri,stop,gate,False)
        writers=[pool.submit(mutate,j) for j in range(nwriters)]
        send=[pool.submit(sender,j) for j in range(senders)]
        reads={r:pool.submit(desk,r) for r in tokens} if not stress else {}
        try:
            start_barrier.wait(timeout=15)
            begin=monotonic()
            gate.set()
            mutations=[f.result() for f in writers]
            responses=[f.result() for f in send]
            end=monotonic()
        finally:
            gate.set()
            stop.set()
        monitor=observer.result()
        read_samples={r:f.result() for r,f in reads.items()}
    bytes_=wal(uri,initial)
    check(one(uri,'SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()')==dead,'Deadlock counter')
    if shards: equal(uri)
    verify_http(port,uri,tokens,shards)
    committed=set()
    ledger=[]
    for stamps,groups,receipt_ids,finished in responses:
        check(not (committed & receipt_ids),'Receipts overlap across senders')
        committed.update(receipt_ids)
        for group,state in groups.items():
            row=query(uri,'SELECT id,last_receive_id,customer,status,severity,duplicate_count FROM alerts WHERE id=%s',(state[0],))
            check(row==[state],'Stored receiver completion differs')
            ledger.append(state[2:])
    return {'elapsed_ms':round(1000*(end-begin),3),'mutations_ms':mutations,'http_senders_ms':[r[0] for r in responses],
            'read_ms':read_samples,'sender_wall_ms':round(1000*(max(r[3] for r in responses)-begin),3) if responses else None,
            'committed_receipts':len(committed),'authorized_groups':len(ledger),
            'events_digest':sha256(json.dumps(sorted(ledger)).encode()).hexdigest(),
            'wal_bytes':bytes_,'monitor':monitor,'deadlocks':0}


def pure_duplicates(uri,port,key,shards):
    # Isolate the cost of evaluating the row-trigger WHEN clause when the
    # three count dimensions really are unchanged under both receiver flows.
    for client in range(4):
        route='zabbix' if client%2==0 else 'generic'
        receipts(port,key,route,client,0,0,steady=True)
    query(uri,'CHECKPOINT')
    start_wal=lsn(uri)
    gate=Barrier(5)
    def run(client):
        route='zabbix' if client%2==0 else 'generic'
        gate.wait(timeout=15)
        received=set()
        samples=[]
        for i in range(1,129):
            a,t=receipts(port,key,route,client,0,i,steady=True)
            check(a['duplicateCount']==i and a['repeat'],'Expected same-state duplicate')
            received.add(a['lastReceiveId'])
            samples.append(t)
        check(len(received)==128,'Duplicate receipt ID in steady stream')
        persisted=query(uri,"SELECT duplicate_count,last_receive_id FROM alerts WHERE resource=%s AND customer='east'",(f'pure-{route}-{client}',))
        check(persisted==[(128,a['lastReceiveId'])],'Steady receipt ledger')
        return samples
    with ThreadPoolExecutor(4) as workers:
        jobs=[workers.submit(run,i) for i in range(4)]
        started=monotonic()
        gate.wait(timeout=15)
        samples=[j.result() for j in jobs]
        elapsed=monotonic()-started
    written=wal(uri,start_wal)
    # Each HTTP worker may flush relation stats on its own schedule, so we do
    # not use asynchronous table stats as proof of no bucket UPDATE.
    if shards:
        equal(uri)
    return {'elapsed_ms':round(elapsed*1000,3),'accepted':512,'sender_ms':samples,'wal_bytes':written}


def placebo(uri,shards):
    if shards==0:
        return None
    start=lsn(uri)
    when=monotonic()
    with closing(connect(uri)) as c:
        c.autocommit=False
        with c.cursor() as q:
            q.execute('LOCK TABLE public.alerts IN SHARE ROW EXCLUSIVE MODE')
            q.execute("""SELECT customer,severity,status,hashtextextended(id,0)&%s,count(*)
                         FROM alerts GROUP BY 1,2,3,4""",(shards-1,))
            groups=q.fetchall()
            c.commit()
    return {'ms':round((monotonic()-when)*1000,3),'wal_bytes':wal(uri,start),'groups':len(groups)}


def flips_equality(uri,shards):
    # The oracle and the maintained result share one MVCC snapshot within each
    # SELECT. Run it outside the timing blocks so scan cost cannot bias results.
    if not shards:
        return None
    stop,gate=Event(),Event()
    with ThreadPoolExecutor(7) as pool:
        ob=pool.submit(observe,uri,stop,gate,True)
        def run(j):
            with closing(connect(uri,'mutation-check')) as c,c.cursor() as q:
                c.autocommit=False
                gate.wait()
                for i in range(32):
                    mutation(q,c,j,i,.002)
        jobs=[pool.submit(run,j) for j in range(6)]
        gate.set()
        try:
            for f in jobs: f.result()
        finally: stop.set()
        report=ob.result()
    check(report['audits']>0,'No concurrency oracle executed')
    equal(uri)
    return report


def main(rig,source):
    check(source==SOURCE,'Wrong source')
    shutil.copyfile(HERE/'count_worker.py',rig/'count_worker.py')
    conf=rig/'config.py'
    conf.write_text("AUTH_REQUIRED=True\nALLOW_READONLY=False\nDATABASE_RAISE_ON_ERROR=True\nCUSTOMER_VIEWS=True\n"
        f"OAUTH2_CLIENT_ID={AUD!r}\nFASTPATH_POOL_SIZE=4\nFASTPATH_INBOUND_PROFILES={PROFILE!r}\n"
        "ADMIN_USERS=['sender@example.invalid']\nDEBUG=False\nALLOWED_ENVIRONMENTS=['Production']\n")
    env=dict(os.environ,ALERTA_SVR_CONF_FILE=str(conf),SECRET_KEY=secrets.token_hex(32))
    tokens={k:bearer(env['SECRET_KEY'],k) for k in SCOPES}
    catalog=db_url('postgres',rig)
    cases=[]
    qual={}
    with cluster(rig,env) as pg:
        key=seed(rig,env)
        for rep,order in enumerate((ARMS,ARMS[::-1],(1,16,0))):
            for shards in order:
                number=100*rep+shards
                name=f'bucket_lab_{number}'
                uri=db_url(name,rig)
                query(catalog,f'CREATE DATABASE {name} TEMPLATE bucket_seed STRATEGY FILE_COPY')
                placebo_measure=None
                if shards:
                    placebo_measure=placebo(uri,shards)
                    query(catalog,f'DROP DATABASE {name}')
                    query(catalog,f'CREATE DATABASE {name} TEMPLATE bucket_seed STRATEGY FILE_COPY')
                installation=install(uri,shards)
                if rep==0:
                    qual[shards]=qualified(rig,env,tokens,shards,number)
                    query(catalog,f'DROP DATABASE {name}')
                    query(catalog,f'CREATE DATABASE {name} TEMPLATE bucket_seed STRATEGY FILE_COPY')
                    install(uri,shards)
                with serve(rig,env,uri,shards) as port:
                    case={'rep':rep+1,'shards':shards,'setup':installation,'scan_placebo':placebo_measure}
                    standalone={}
                    for r in tokens:
                        durations=[]
                        for _ in range(24):
                            code,_,elapsed,used=http(port,tokens[r],'/alerts/count')
                            check(code==200 and used==('bucket' if shards else 'original'),'Standalone count path')
                            durations.append(elapsed)
                        standalone[r]=durations
                    case['standalone_http_ms']=standalone
                    case['mixed']=traffic(uri,port,key,tokens,shards,'mixed')
                    case['hot_counters']=traffic(uri,port,key,tokens,shards,'hot_counters')
                    case['steady_duplicates']=pure_duplicates(uri,port,key,shards)
                    if shards:
                        case['final_buckets']=query(uri,'SELECT count(*),count(*) FILTER (WHERE n=0) FROM lab_count.totals')[0]
                    print('Committed mixed and hot trial',shards,rep+1,file=sys.stderr,flush=True)
                query(catalog,f'DROP DATABASE {name}')
                cases.append(case)
    check(len({case['mixed']['events_digest'] for case in cases})==1,'Sender outcome differs across clones')
    return {'source':source,'harness':command(['git','rev-parse','HEAD'],env,HERE),'postgres':pg,
            'wheel_sha256':sha256(next((rig/'wheels').glob('*.whl')).read_bytes()).hexdigest(),
            'cpu_affinity':len(os.sched_getaffinity(0)),'seed_background':100000,'qualification':qual,'cases':cases}


if __name__=='__main__':
    print(json.dumps(main(Path(sys.argv[1]),sys.argv[2]),separators=(',',':')))
