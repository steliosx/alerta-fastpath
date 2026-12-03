"""Two installed wheels, real per-tenant API calls and PostgreSQL frame accounting."""
import argparse
from contextlib import closing, contextmanager, ExitStack
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time
from uuid import UUID

import psycopg2

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from wire import proxy
from materialized import run_differential

ARMS=('control','candidate','materialized')
SHAPES={'shallow':(2,False,'unique'), 'deep_narrow':(100,False,'unique'), 'deep_wide':(100,True,'unique'),
        'tie_first':(100,True,'first'),'tie_second':(100,True,'second'),'tie_null':(100,True,'null'),
        'legacy_correlated':(121,True,'all')}
OPS=('duplicate','ack','recovery')
PORT=17689
REPS=20
ROLE='postgres'
ROOT=HERE.parents[1]


def check(condition,why):
    if not condition:
        raise ValueError(why)


def command(args,**kw):
    return subprocess.run([str(a) for a in args],text=True,capture_output=True,check=True,timeout=90,**kw).stdout.strip()


def dburl(name,path):
    return f'postgresql://{ROLE}@/{name}?host={path}&port={PORT}&sslmode=disable&gssencmode=disable'


def connect(name,path):
    c=psycopg2.connect(dburl(name,path));c.autocommit=True
    return c


def scalar(cur,statement,args=None):
    cur.execute(statement,args)
    return cur.fetchone()[0]


def hash_json(obj):
    return sha256(json.dumps(obj,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def http(port,path,key=None,method='GET',data=None):
    conn=HTTPConnection('127.0.0.1',port,timeout=20)
    try:
        headers={'Accept-Encoding':'identity','Content-Type':'application/json'}
        if key:
            headers['Authorization']='Key '+key
        t=time.perf_counter_ns()
        conn.request(method,path,body=json.dumps(data) if data is not None else None,headers=headers)
        resp=conn.getresponse();raw=resp.read(2**22+1)
        ms=(time.perf_counter_ns()-t)/1e6
        check(len(raw)<=2**22,'Oversized HTTP fixture response')
        return resp.status,json.loads(raw),round(ms,4)
    finally:
        conn.close()


@contextmanager
def cluster(rig):
    pg=Path(os.environ['FASTPATH_PG_BINDIR'])
    command([pg/'initdb','--no-locale','-E','UTF8','-A','trust','-U',ROLE,'-D',rig/'pg'])
    command([pg/'pg_ctl','-D',rig/'pg','-l',rig/'postgres.log','-o',
             f"-h '' -k {rig} -p {PORT} -c shared_buffers=40MB",'-w','start'])
    try:
        yield command([pg/'postgres','--version'])
    finally:
        command([pg/'pg_ctl','-D',rig/'pg','-m','fast','-w','stop'])


@contextmanager
def worker(rig,arm,name,sockdir,key):
    venv=rig/arm/'venv'
    env={**os.environ,'DATABASE_URL':dburl(name,sockdir),'ALERTA_SVR_CONF_FILE':str(rig/'config.py'),
         'EXPECTED_VENV':str(venv)}
    with socket.socket() as sock, (rig/(arm+'.private.log')).open('w') as log:
        sock.bind(('127.0.0.1',0));sock.listen(12)
        port=sock.getsockname()[1]
        proc=subprocess.Popen([str(venv/'bin/gunicorn'),'--workers','1','--threads','1','--bind',
                              f'fd://{sock.fileno()}','installed_app:app()'],cwd=rig,env=env,stdout=log,
                             stderr=log,pass_fds=(sock.fileno(),))
        try:
            for _ in range(150):
                if proc.poll() is not None:
                    raise ValueError('Isolated installed worker failed to boot')
                try:
                    if http(port,'/alerts/count',key)[0]==200:
                        break
                except OSError:
                    pass
                time.sleep(.05)
            else:
                raise ValueError('Worker readiness failed')
            yield port
        finally:
            proc.terminate()
            try: proc.wait(8)
            except subprocess.TimeoutExpired: proc.kill();proc.wait(5)


def packet(shape,recovery=False):
    return {'host':'bench-tr-'+shape,'trigger_id':'7','event_id':'999','event_value':0 if recovery else 1,
            'event_nseverity':5}


def seed(rig):
    with closing(connect('postgres',rig)) as admin,admin.cursor() as cur:
        cur.execute('CREATE DATABASE seed')
    keys={}
    for tenant in ('east','west'):
        env={**os.environ,'DATABASE_URL':dburl('seed',rig),'ALERTA_SVR_CONF_FILE':str(rig/'config.py')}
        key=command([rig/'control/venv/bin/alertad','key','--force','--username','fixture@example.invalid',
                     '--scope','read:alerts','--scope','write:webhooks','--scope','write:alerts','--duration','10800',
                     '--customer',tenant],cwd=rig,env=env)
        check(len(key)==40 and key not in keys.values(),'Invalid disposable scoped key')
        keys[tenant]=key
    with worker(rig,'control','seed',rig,keys['east']) as port:
        parents={}
        for shape in SHAPES:
            for tenant in keys:
                code,obj,_=http(port,'/webhooks/zabbix',keys[tenant],'POST',packet(shape))
                check(code==201 and obj['alert']['customer']==tenant,'Wrong scoped ingress seed')
                parents[shape,tenant]=obj['id']
    with closing(connect('seed',rig)) as db, db.cursor() as c:
        c.execute("""INSERT INTO alerts (id,resource,event,environment,customer,severity,status,history)
          SELECT md5('background-'||i)::uuid::text,'background-'||i,'fixture','Production','background','major','open','{}'
          FROM generate_series(1,100000) i""")
        for shape,(depth,wide,tie) in SHAPES.items():
            c.execute("""UPDATE alerts a SET attributes = coalesce(attributes,'{}') ||
                jsonb_build_object('evidence',CASE WHEN %s THEN (SELECT string_agg(md5('parent-'||j),'')
                  FROM generate_series(1,96) j) ELSE 'small' END),
                history=ARRAY(SELECT ROW(md5(customer||'-'||%s||'-'||j), event, severity, status, value,
                  'row-'||j||CASE WHEN %s THEN (SELECT string_agg(md5(j::text||'-'||n),'') FROM generate_series(1,16)n)
                                      ELSE '' END,
                  'status',CASE WHEN %s='null' AND j<=2 THEN NULL
                   ELSE timestamp '2024-01-01' - (CASE WHEN %s='all' THEN 1 WHEN %s='first' AND j<=2 THEN 1
                         WHEN %s='second' AND j IN (2,3) THEN 2 ELSE j END)*interval '1 second' END,
                  'fixture-history', 300+j)::history FROM generate_series(1,%s) j ORDER BY j)
                WHERE resource=%s""",(wide,shape,wide,tie,tie,tie,tie,depth,'bench-tr-'+shape))
        # This distinct parent qualifies because of its correlate array. All its own historical event names differ.
        c.execute("""INSERT INTO alerts SELECT (jsonb_populate_record(NULL::alerts,to_jsonb(a) ||
                jsonb_build_object('id','zz-related-'||customer,'event','legacy.parent','correlate',jsonb_build_array('zabbix.trigger.7'),
                    'history',to_jsonb(ARRAY(SELECT ROW(md5('legacy-'||customer||'-'||j),'prior-legacy-event',severity,status,
                            value,'related-'||j,'status',timestamp '2023-12-31 23:59:59','fixture-history',700+j)::history
                          FROM generate_series(1,121) j ORDER BY j))))).* FROM alerts a WHERE resource='bench-tr-legacy_correlated'""")
        c.execute("CREATE TABLE bench_seed AS SELECT * FROM alerts WHERE resource LIKE 'bench-tr-%'")
        c.execute("VACUUM ANALYZE alerts")
    with closing(connect('postgres',rig)) as admin,admin.cursor() as cur:
        for arm in ARMS:
            cur.execute(f'CREATE DATABASE {arm} TEMPLATE seed STRATEGY FILE_COPY')
    return parents,keys


def snapshot(cur,table,ident):
    return scalar(cur,f'SELECT to_jsonb(a) FROM {table} a WHERE id=%s',(ident,))


def normalize(row,original):
    model=dict(row)
    # Every generated receipt is verified as a UUID; old IDs/text preserve their full identity.
    initial_history={x['id'] for x in original['history']}
    generated={}
    def generated_id(value):
        if value==original['id'] or value in initial_history or value==original['last_receive_id']:
            return value
        UUID(value)
        return generated.setdefault(value, f'new-{len(generated)+1}')
    model['last_receive_id']=generated_id(row['last_receive_id'])
    for field in ('create_time','receive_time','last_receive_time','update_time'):
        if row[field]!=original[field]:
            check(row[field] is not None and row[field]>=original['create_time'],'Invalid updated timestamp')
            model[field]='new-time'
    model['history']=[]
    for entry in row['history']:
        item=dict(entry)
        if entry['id'] not in initial_history:
            item['id']=generated_id(item['id'])
            check(item['update_time'] is not None and item['update_time']>=original['create_time'],'Invalid new history time')
            item['update_time']='new-time'
        model['history'].append(item)
    return model


def exercise(db,port,key,shape,op,ident):
    with db.cursor() as c:
        original=snapshot(c,'bench_seed',ident)
        c.execute('DELETE FROM alerts WHERE id=%s',(ident,))
        c.execute('INSERT INTO alerts SELECT * FROM bench_seed WHERE id=%s',(ident,))
        if op=='ack':
            response,payload,ms=http(port,'/alert/'+ident+'/action',key,'PUT',{'action':'ack','timeout':600,'text':'desk ACK'})
        else:
            response,payload,ms=http(port,'/webhooks/zabbix',key,'POST',packet(shape,op=='recovery'))
        check(response==(200 if op=='ack' else 201) and payload['status']=='ok',f'{shape}/{op} HTTP {response}')
        stored=snapshot(c,'alerts',ident)
        if op!='ack':
            alert=payload['alert']
            check(alert['id']==payload['id']==ident and alert['customer']=='east' and alert['status']==stored['status']
                  and alert['lastReceiveId']==stored['last_receive_id'] and alert['duplicateCount']==stored['duplicate_count']
                  and sorted(h['id'] for h in alert['history'])==sorted(h['id'] for h in stored['history']),
                  f'{shape}/{op}: response disagrees with durable state')
            # The published alert orders history oldest first. NULL legacy times are
            # synthesized by History on serialization. Check their membership above
            # and compare all durable timestamps in the endpoint's order separately.
            present=[h for h in stored['history'] if h['update_time'] is not None]
            present_ids={h['id'] for h in present}
            check([h['id'] for h in alert['history'] if h['id'] in present_ids] ==
                  [h['id'] for h in sorted(present,key=lambda h:h['update_time'])],
                  f'{shape}/{op}: public chronological history order differs')
        if op=='duplicate':
            check(stored['status']=='open' and stored['duplicate_count']==1 and stored['repeat']
                  and stored['history']==original['history'][:100], 'Wrong preserved or legacy-trimmed duplicate history')
        elif op=='ack':
            check(stored['status']=='ack' and stored['history'][0]['type']=='ack','Wrong ACK transition')
        elif op=='recovery':
            check(stored['severity']=='normal' and stored['status']=='closed' and stored['history'][0]['severity']=='normal',
                  'Wrong recovery transition')
        stable=normalize(stored,original)
        return ms, {'http':response,'status':stored['status'],'severity':stored['severity'],'duplicate_count':stored['duplicate_count'],
                    'rows':len(stored['history']),'full_state_sha256':hash_json(stable),
                    'ordered_history_sha256':hash_json(stable['history']),
                    'history_prefix':[[h['type'],h['status'],h['severity'],h['timeout']] for h in stable['history'][:3]]}


def untouched(db):
    with db.cursor() as c:
        return scalar(c,"""SELECT bool_and(to_jsonb(a)=to_jsonb(s)) AND count(*)=(SELECT count(*) FROM bench_seed WHERE customer='west' OR id LIKE 'zz-related-%')
                          FROM bench_seed s JOIN alerts a USING(id) WHERE s.customer='west' OR s.id LIKE 'zz-related-%'""")


def run(args):
    rig=args.rig
    (rig/'config.py').write_text("FASTPATH_LAB_MATERIALIZED_TRANSITION=True\n" + "AUTH_REQUIRED=True\nALLOW_READONLY=False\nSIGNUP_ENABLED=False\nDEBUG=False\n"
        "CUSTOMER_VIEWS=True\nFASTPATH_POOL_SIZE=2\nHISTORY_ON_VALUE_CHANGE=True\nBASE_URL='https://transition.invalid/'\n"
        "ADMIN_USERS=['fixture@example.invalid']\nSECRET_KEY="+repr(secrets.token_hex(32))+'\n')
    (rig/'installed_app.py').write_text("""from pathlib import Path
import os
import alerta
from alerta.fastpath import create_app
def app():
    if not Path(alerta.__file__).resolve().is_relative_to(Path(os.environ['EXPECTED_VENV']).resolve()):
        raise RuntimeError('Incorrect installed source')
    return create_app()
""")
    details={arm:{'source':getattr(args,arm),'wheel_sha256':sha256(next((rig/arm/'wheels').glob('*.whl')).read_bytes()).hexdigest()} for arm in ARMS}
    results={}
    cases=[(s,op) for s in SHAPES for op in OPS if not (s=='legacy_correlated' and op=='recovery')]
    with cluster(rig) as version:
        parents,keys=seed(rig)
        with ExitStack() as s:
            db={a:s.enter_context(closing(connect(a,rig))) for a in ARMS}
            ports={a:s.enter_context(worker(rig,a,a,rig,keys['east'])) for a in ARMS}
            for a in ARMS:
                check(http(ports[a],'/alert/'+parents['deep_wide','west'],keys['east'])[0]==404,'Cross-tenant GET exposed parent')
            for i,(shape,op) in enumerate(cases):
                rows={}
                for rep in range(REPS+1):
                    start=(rep+i)%len(ARMS)
                    for a in ARMS[start:]+ARMS[:start]:
                        ms,eff=exercise(db[a],ports[a],keys['east'],shape,op,parents[shape,'east'])
                        if a not in rows:
                            rows[a]={'samples_ms':[],'effect':eff}
                        check(rows[a]['effect']==eff,f'{a} unstable effect {shape}/{op}')
                        if rep: rows[a]['samples_ms'].append(ms)
                check(all(rows['control']['effect']==rows[a]['effect'] for a in ARMS),f'Effects differ {shape}/{op}')
                results[shape+'/'+op]=rows
            check(all(untouched(d) for d in db.values()),'Foreign or related parent changed during timings')
        for a in ARMS:
            socket_dir=rig/('wire-'+a)
            with proxy(rig/f'.s.PGSQL.{PORT}',socket_dir,PORT) as observer, closing(connect(a,rig)) as db, worker(rig,a,a,socket_dir,keys['east']) as port:
                for shape,op in cases:
                    mark=observer.mark()
                    _,eff=exercise(db,port,keys['east'],shape,op,parents[shape,'east'])
                    traces=observer.since(mark)
                    expected=[100] if a=='control' else ([3,100] if SHAPES[shape][2]!='unique' else [3])
                    if a=='materialized':
                        expected=[2]
                    check([t['limit'] for t in traces]==expected,f'{a}/{shape}/{op} observed {[t["limit"] for t in traces]}, expected {expected}')
                    arm=results[shape+'/'+op][a]
                    check(eff==arm['effect'],'Wire diagnostics changed result')
                    arm['history_selects']=traces
                    check([q['rows'] for q in traces]==[min(limit,SHAPES[shape][0]) for limit in expected],
                          f'{a}/{shape}/{op}: unexpected transition-query row counts')
                check(untouched(db),'Foreign or related parent changed in trace')
        differential=run_differential(rig,PORT,connect)
    for name,arms in results.items():
        reference=arms['control']['history_selects'][-1]['first_two']
        for arm in ARMS:
            arms[arm]['matches_reference_pair']=(reference==arms[arm]['history_selects'][-1]['first_two'])
    return {'wheels':details,'postgres':version,'cases':results,'differential':differential,
            'background_alerts':100000,'measured_pairs':REPS,'harness':command(['git','-C',ROOT,'rev-parse','HEAD'])}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',required=True,action='store_true')
    p.add_argument('--materialized',required=True);p.add_argument('--control',required=True);p.add_argument('--candidate',required=True);p.add_argument('--rig',type=Path,required=True)
    print(json.dumps(run(p.parse_args()),separators=(',',':')))
