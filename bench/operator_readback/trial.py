"""Compare installed console readbacks on private PostgreSQL and in Chromium at 50 ms."""
import argparse
from contextlib import closing, contextmanager, ExitStack
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import time
from uuid import uuid5, NAMESPACE_DNS

import psycopg2

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from pool_matrix import command, daemon, db_url, wait_ready

ARMS = ('control', 'candidate')
SIZES = ('deep', 'quoted', 'escaped', 'jsonlike', 'nulls', 'shallow')
PAIRS = 8
PG_PORT = 17432
ROWS = 100_000
PROFILE = 'desk@example.invalid'


def check(ok, msg):
    if not ok:
        raise ValueError(msg)


def ident(name):
    return str(uuid5(NAMESPACE_DNS, 'operator.fixture.invalid/' + name))


def api(port, key, path, method='GET', body=None):
    headers = {'Content-Type': 'application/json'}
    if key:
        headers['Authorization'] = 'Key ' + key
    with closing(HTTPConnection('127.0.0.1', port, timeout=12)) as conn:
        conn.request(method, path, body=json.dumps(body) if body is not None else None, headers=headers)
        response = conn.getresponse()
        data = response.read(2**20)
        return response.status, json.loads(data), len(data), response.getheader('Cache-Control')


@contextmanager
def cluster(rig, env):
    pg = Path(os.environ['FASTPATH_PG_BINDIR'])
    command([pg/'initdb', '--no-locale', '-E', 'UTF8', '-A', 'trust', '-D', rig/'pg'], env, rig)
    command([pg/'pg_ctl', '-D', rig/'pg', '-l', rig/'pg.log', '-w', '-o',
             f"-h '' -k {rig} -p {PG_PORT} -c shared_buffers=40MB", 'start'], env, rig)
    try:
        yield command([pg/'postgres', '--version'], env, rig)
    finally:
        command([pg/'pg_ctl', '-D', rig/'pg', '-m', 'fast', '-w', 'stop'], env, rig)


@contextmanager
def worker(rig, env, arm, key, mode='stock'):
    venv = rig/arm/'venv'
    run_env = dict(env, LAB_CAST_ARM=arm, LAB_SITE_MODE=mode, EXPECTED_VENV=str(venv), DATABASE_URL=db_url(arm, rig))
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(8)
        port = listener.getsockname()[1]
        args = [venv/'bin/gunicorn', '--workers', '1', '--threads', '1', '--bind',
                f'fd://{listener.fileno()}', 'app_fixture:application()']
        with daemon(args, run_env, rig, rig/(arm + '.log'), (listener.fileno(),)) as proc:
            wait_ready(proc, lambda: api(port, key, '/alerts/count')[0] == 200)
            yield port


def connection(rig, name):
    db = psycopg2.connect(db_url(name, rig))
    db.autocommit = True
    return db


def insert_parent(cur, label, customer, depth, alert_id=None):
    target = alert_id or ident(customer+'/'+label)
    cur.execute("""
        INSERT INTO alerts (id,resource,event,environment,severity,status,correlate,service,
            "group",value,text,tags,attributes,origin,type,create_time,timeout,duplicate_count,repeat,
            previous_severity,trend_indication,receive_time,last_receive_id,last_receive_time,update_time,
            history,customer)
        VALUES (%(id)s,%(label)s,'Capacity','Production','major','open','{}',ARRAY['Desk'],'Ops','1','Alert',
            '{}',jsonb_build_object('sample',CASE WHEN %(depth)s>2 THEN repeat('attribute-',256) ELSE 'a' END),
            'sender','exceptionAlert','2026-01-01',3600,0,false,'normal','noChange','2026-01-01',
            %(id)s,'2026-01-01',NULL,ARRAY(
                SELECT ROW(md5(%(id)s || i),'Capacity','major','open','1',CASE WHEN %(label)s LIKE 'desk-jsonlike-%%' THEN repeat('{"fan":"two","interval":8},',64)
                       WHEN %(label)s LIKE 'desk-nulls-%%' THEN CASE WHEN i%%2=0 THEN NULL ELSE '' END
                       WHEN %(depth)s>2 THEN (CASE WHEN %(label)s LIKE 'desk-quoted-%%' THEN ',prior host (site) '
                                  WHEN %(label)s LIKE 'desk-escaped-%%' THEN chr(92)||'route "a"'
                                  ELSE '' END) || (SELECT string_agg(md5(%(id)s || i::text || '/' || j),'') FROM generate_series(1,64) j)
                       ELSE 'first event' END,'status',timestamp '2026-01-01' - i*interval '1 second',
                       'fixture',3600)::history FROM generate_series(1,%(depth)s) i ORDER BY i),%(customer)s)
        """, dict(id=target, label=label, depth=depth, customer=customer))
    return target


def seed(rig, env):
    with closing(connection(rig,'postgres')) as admin, admin.cursor() as cur:
        cur.execute('CREATE DATABASE seed')
    key_env = dict(env, DATABASE_URL=db_url('seed', rig))
    keys = {}
    for name, customer, scopes in [('desk','east',('read:alerts','write:alerts')),
                                   ('foreign','west',('read:alerts','write:alerts')),
                                   ('webhook','east',('write:webhooks',))]:
        args = [rig/'control/venv/bin/alertad','key','--force','--username',PROFILE,'--customer',customer,
                '--duration','3600']
        for scope in scopes:
            args.extend(['--scope', scope])
        keys[name] = command(args, key_env, rig)
    check(len(set(keys.values())) == 3 and all(len(v) == 40 for v in keys.values()), 'Invalid synthetic API keys')
    cases = []
    with closing(connection(rig,'seed')) as db, db.cursor() as c:
        c.execute("""INSERT INTO alerts(id,resource,event,environment,severity,status,customer,last_receive_time)
                     SELECT md5('background'||i)::uuid::text,'bg-'||i,'Other','Testing','normal','closed','background',
                            timestamp '2020-01-01' FROM generate_series(1,%s)i""", (ROWS,))
        for i in range(PAIRS + 1):
            for size,depth in [('shallow',1),('deep',99)]:
                label=f'desk-{size}-{i}'
                cases.append(dict(id=insert_parent(c,label,'east',depth),resource=label,size=size,warm=i==0))
                insert_parent(c,label,'west',depth)
        for shape in ('quoted','escaped','jsonlike','nulls'):
            insert_parent(c,'desk-'+shape+'-1','east',99)
        for label in ('lost', 'deleted', 'reopened', 'transferred'):
            insert_parent(c,label,'east',1)
        insert_parent(c,'legacy','east',1,'site-legacy-21')
        c.execute('CREATE TABLE snapshot AS SELECT * FROM alerts WHERE customer IN (\'east\',\'west\')')
        c.execute('VACUUM ANALYZE alerts')
    with closing(connection(rig,'postgres')) as admin,admin.cursor() as c:
        for arm in ARMS:
            c.execute(f'CREATE DATABASE {arm} TEMPLATE seed STRATEGY FILE_COPY')
    return keys,cases


def projection_cases(rig,port,keys):
    public = '/alert/site-legacy-21'
    projection = '?view=operator-ack'
    key = keys['desk']
    full = api(port,key,public)[1]['alert']
    narrow = api(port,key,public+projection)
    fields = ('id','resource','status','updateTime')
    check(narrow[0]==200 and narrow[1]['alert']=={k:full[k] for k in fields}
          and narrow[1]['alert']['updateTime'] is None and 'no-store' in narrow[3],
          'Legacy exact or null time did not match full detail')
    check(api(port,key,'/alert/site-legacy'+projection)[0]==404,'Legacy alias admitted as exact readback')
    for provided,code in [(None,401),(keys['foreign'],404),(keys['webhook'],403)]:
        check(api(port,provided,public+projection)[0]==code,'Read scope or tenant not enforced')
    results = {}
    with closing(connection(rig,'candidate')) as db, db.cursor() as c:
        for scenario in ('deleted','transferred','reopened'):
            target = ident('east/'+scenario)
            path = '/alert/'+target
            check(api(port,key,path+'/action','PUT',{'action':'ack'})[0]==200,'Setup ACK failed')
            if scenario=='deleted':
                c.execute('DELETE FROM alerts WHERE id=%s',(target,))
            elif scenario=='transferred':
                c.execute("UPDATE alerts SET customer='west' WHERE id=%s",(target,))
            else:
                check(api(port,key,path+'/action','PUT',{'action':'unack'})[0]==200,'Reopen failed')
            read = api(port,key,path+projection)
            if scenario=='reopened':
                full = api(port,key,path)[1]['alert']
                check(read[0]==200 and read[1]['alert']=={k:full[k] for k in fields} and full['status']=='open',
                      'Reopened alert not observed independently')
            else:
                check(read[0]==404,'Invisible alert visible after action')
            results[scenario] = read[0]
        c.execute("UPDATE alerts SET status=NULL WHERE id='site-legacy-21'")
        full = api(port,key,public)[1]['alert']
        check(api(port,key,public+projection)[1]['alert']=={k:full[k] for k in fields},'Nullable status differs')
        results['legacy_null_status'] = full['status']
    return results


def verify_db(rig,arm,cases):
    with closing(connection(rig,arm)) as db,db.cursor() as c:
        c.execute("""SELECT count(*) FROM snapshot s JOIN alerts a USING(id)
                     WHERE s.customer='west' AND to_jsonb(a)=to_jsonb(s)""")
        check(c.fetchone()[0]==len(cases),'Foreign fixture changed')
        for case in [*cases,dict(id=ident('east/lost'))]:
            c.execute("""SELECT a.status,h."user" FROM alerts a,unnest(a.history) h
                         WHERE a.id=%s AND h.type='ack'""",(case['id'],))
            check(c.fetchall()==[('ack',PROFILE)],'Expected exactly one durable ACK by the scoped desk')


def sampled_get(port, key, path):
    with closing(HTTPConnection('127.0.0.1', port, timeout=12)) as conn:
        start=time.perf_counter_ns()
        conn.request('GET',path,headers={'Authorization':'Key '+key, 'Accept-Encoding':'identity'})
        response=conn.getresponse()
        raw=response.read(2**20)
        wall=(time.perf_counter_ns()-start)/1_000_000
        cpu=float(response.getheader('Server-Timing').split('dur=')[1])
        return response.status,raw,dict(wall_ms=round(wall,5),worker_cpu_ms=cpu,bytes=len(raw))


def measured_reads(rig, env, keys):
    evidence={}
    for mode in ('stock','serializer','lookup'):
        with ExitStack() as ready:
            ports={a:ready.enter_context(worker(rig,env,a,keys['desk'],mode)) for a in ARMS}
            for size in SIZES:
                label=f'desk-{size}-1'
                target=ident('east/'+label)
                path='/alert/'+target
                expected=None
                full_digest=None
                for a in ARMS:
                    status,body,_,_ = api(ports[a],keys['desk'],path)
                    check(status==200,'Reference detail unavailable')
                    full=body['alert']
                    normalized=json.dumps(full,sort_keys=True).encode()
                    digest=sha256(normalized).hexdigest()
                    if full_digest is not None:
                        check(full_digest==digest,'Full detail/history changed across casters')
                    full_digest=digest
                    view={k:full[k] for k in ('id','resource','status','updateTime') if k in full}
                    if mode!='stock':
                        check(view=={'id':target,'resource':'redacted-'+str(1 if size=='shallow' else 99),'status':'site-open'},
                              f'{mode} full detail did not use site behavior')
                    if expected is not None:
                        check(view==expected,'Site reference differs by build')
                    expected=view
                    code,_,_,_=api(ports[a],keys['foreign'],path+'?view=operator-ack')
                    check(code==404,'Protected row visible to foreign tenant')
                # Warm both workers in alternating order before sampling the shape.
                for warmup in range(12):
                    for a in ARMS if warmup%2 else ARMS[::-1]:
                        status,_,_=sampled_get(ports[a],keys['desk'],path+'?view=operator-ack')
                        check(status==200,'Paired GET warmup failed')
                rows={a:[] for a in ARMS}
                bodyhash=None
                for rep in range(101):
                    for a in ARMS if rep%2==0 else ARMS[::-1]:
                        status,raw,sample=sampled_get(ports[a],keys['desk'],path+'?view=operator-ack')
                        check(status==200 and json.loads(raw)['alert']==expected,'Projected read changed authorized data')
                        digest=sha256(raw).hexdigest()
                        if bodyhash is not None:
                            check(digest==bodyhash,'Raw projected HTTP responses differ')
                        bodyhash=digest
                        if rep:
                            rows[a].append(sample)
                full_samples = {}
                raw_detail_hash = None
                if mode=='stock':
                    full_samples = {a:[] for a in ARMS}
                    for rep in range(41):
                        for a in (ARMS if rep%2 else ARMS[::-1]):
                            status,raw,sample=sampled_get(ports[a],keys['desk'],path)
                            check(status==200 and json.loads(raw)['alert']['id']==target,'Full detail lost target')
                            h=sha256(raw).hexdigest()
                            check(raw_detail_hash in (None,h),'Full response bytes differ between arms')
                            raw_detail_hash=h
                            if rep:
                                full_samples[a].append(sample)
                evidence[mode+'/'+size]=dict(samples=rows,body_sha256=bodyhash,full_detail_sha256=full_digest,
                    full_samples=full_samples,raw_detail_sha256=raw_detail_hash)
    return evidence


def run(args):
    rig = args.rig
    shutil.copyfile(HERE/'app_fixture.py',rig/'app_fixture.py')
    (rig/'config.py').write_text("import os\nFASTPATH_HISTORY_TOKENIZER=os.environ.get('LAB_CAST_ARM')=='candidate'\nAUTH_REQUIRED=True\nALLOW_READONLY=False\nSIGNUP_ENABLED=False\nDEBUG=False\n"
        "CUSTOMER_VIEWS=True\nFASTPATH_OPERATOR_CONSOLE=True\nFASTPATH_POOL_SIZE=2\nAUTO_REFRESH_INTERVAL=60000\n"
        "BASE_URL='https://readback.invalid/'\nADMIN_USERS=['desk@example.invalid']\nSECRET_KEY="+repr(secrets.token_hex(32))+'\n')
    env = dict(os.environ, ALERTA_SVR_CONF_FILE=str(rig/'config.py'))
    with cluster(rig,env) as version:
        keys,cases=seed(rig,env)
        oracle={a:json.loads(subprocess.check_output([rig/a/'venv/bin/python','-I',HERE/'cast_oracle.py',a],
                    env=dict(env,DATABASE_URL=db_url(a,rig)),cwd=rig,text=True,timeout=60)) for a in ARMS}
        check(oracle['control']==oracle['candidate'],'Native server-produced casts disagree across wheels')
        reads=measured_reads(rig,env,keys)
        with ExitStack() as stack:
            ports={a:stack.enter_context(worker(rig,env,a,keys['desk'])) for a in ARMS}
            integrity = projection_cases(rig,ports['candidate'],keys)
            settings=dict(ports=ports,key=keys['desk'],cases=cases,lostId=ident('east/lost'),
                          foreignId=ident('west/desk-deep-1'))
            driver=subprocess.run(['node',str(HERE/'browser.cjs')],input=json.dumps(settings),env=env,cwd=rig,
                                  text=True,capture_output=True,timeout=180)
            if driver.returncode:
                raise RuntimeError(driver.stderr.strip() or 'Synthetic browser trial failed')
            browser=json.loads(driver.stdout)
            for arm in ARMS:
                verify_db(rig,arm,cases)
    return dict(postgres=version,background=ROWS,integrity=integrity,timings=browser,reads=reads,oracle=oracle,
                wheels={a:dict(source=getattr(args,a),sha256=sha256(next((rig/a/'wheels').glob('*.whl')).read_bytes()).hexdigest()) for a in ARMS},
                harness=command(['git','rev-parse','HEAD'],os.environ,HERE))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',required=True,action='store_true')
    parser.add_argument('--control',required=True)
    parser.add_argument('--candidate',required=True)
    parser.add_argument('--rig',type=Path,required=True)
    print(json.dumps(run(parser.parse_args()),separators=(',',':')))
