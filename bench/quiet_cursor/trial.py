"""Actual scoped HTTP reads from two pinned wheels on one isolated PostgreSQL database."""
from base64 import urlsafe_b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime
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
from unittest.mock import patch
from urllib.parse import urlencode

import jwt
import psycopg2
from itsdangerous import URLSafeTimedSerializer
from itsdangerous.timed import TimestampSigner

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from pool_matrix import command, daemon, db_url, wait_ready

ARMS = ('control', 'candidate')
SIZES = (0, 1, 10, 11, 35)
MODES = tuple(f'quiet{n}' for n in SIZES) + ('full35', 'delta35')
DESKS = 32
SLOTS = 12
PERIOD = 0.32
AUD = 'desk.test.invalid'
CHANGES = '/alerts/queue/changes'


def check(ok, message):
    if not ok:
        raise ValueError(message)


def jwt_for(secret, desk, n, scope='read:alerts'):
    now = int(time.time())
    name = 'desk-' + str(desk)
    return 'Bearer ' + jwt.encode(dict(sub=name, typ='Bearer', iss='https://desk.test.invalid', preferred_username=name,
        aud=AUD, iat=now, nbf=now, exp=now+3600, customers=['site-'+str(n)], scope=scope), secret, algorithm='HS256')


def http(port, auth, path=CHANGES, body=None):
    with closing(HTTPConnection('127.0.0.1', port, timeout=15)) as conn:
        start = time.perf_counter_ns()
        conn.request('POST' if body is not None else 'GET', path,
                     body=json.dumps(body, separators=(',', ':')) if body is not None else None,
                     headers={'Authorization':auth, 'Content-Type':'application/json', 'Accept-Encoding':'identity'})
        response = conn.getresponse()
        raw = response.read(65537)
        us = (time.perf_counter_ns() - start) // 1000
        check(len(raw) <= 65536, 'Oversize desk body')
        return response.status, raw, us, response.getheader('X-Lab-Trace'), response.getheader('Cache-Control')


def execute(uri, sql, args=()):
    with closing(psycopg2.connect(uri)) as conn:
        conn.autocommit = True
        with conn.cursor() as c:
            c.execute(sql, args)
            return c.fetchall() if c.description else []


@contextmanager
def cluster(rig, env):
    pg = Path(env['FASTPATH_PG_BINDIR'])
    command([pg/'initdb', '--no-locale', '-E', 'UTF8', '-A', 'trust', '-D', rig/'pg'], env, rig)
    command([pg/'pg_ctl', '-D', rig/'pg', '-l', rig/'pg.log', '-w', '-o',
             f"-h '' -k {rig} -p 17432 -c shared_buffers=64MB", 'start'], env, rig)
    try:
        yield command([pg/'postgres','--version'], env, rig)
    finally:
        command([pg/'pg_ctl','-D',rig/'pg','-m','fast','-w','stop'], env, rig)


def seed(rig, env):
    execute(db_url('postgres', rig), 'CREATE DATABASE windows')
    uri = env['DATABASE_URL']
    key = command([rig/'control/venv/bin/alertad', 'key', '--force', '--username','admin@example.invalid',
                   '--scope','admin','--duration','3600'], env, rig)
    check(len(key) == 40, 'Admin schema bootstrap')
    execute(uri, """INSERT INTO alerts(id,resource,event,environment,severity,status,customer,last_receive_time,update_time)
        SELECT md5('bg'||i)::uuid::text,'unrelated-'||i,'External','Production','normal','closed','outside',
               timestamp '2020-01-01',NULL FROM generate_series(1,100000)i""")
    for n in SIZES:
        execute(uri, """INSERT INTO alerts(id,resource,event,environment,severity,status,customer,last_receive_time,update_time)
           SELECT 'site-'||%(n)s||'-'||lpad(i::text,3,'0'),'router-'||i,'Interface','Production','major','open','site-'||%(n)s,
                  timestamp '2020-01-01'+i*interval '1 second',NULL FROM generate_series(1,%(n)s)i""", {'n':n})
    execute(uri, 'CREATE INDEX desk_order ON alerts(customer,last_receive_time DESC,id DESC)')
    execute(uri, 'VACUUM ANALYZE alerts')


@contextmanager
def worker(rig, env, arm, trace):
    venv = rig/arm/'venv'
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(128)
        port = listener.getsockname()[1]
        args = [venv/'bin/gunicorn','--workers','1' if trace else '2','--threads','2','--no-control-socket',
                '--bind',f'fd://{listener.fileno()}','quiet_worker:application()']
        with daemon(args, dict(env, QUALIFIED_VENV=str(venv), TRACE_WORKER=str(int(trace))), rig,
                    rig/f'{arm}-{trace}.log', (listener.fileno(),)) as proc:
            try:
                wait_ready(proc, lambda:http(port,jwt_for(env['SECRET_KEY'],0,1),body={})[0]==200)
            except Exception:
                print((rig/f'{arm}-{trace}.log').read_text()[-5000:], file=sys.stderr)
                raise
            yield port, proc


def ids(n):
    return [f'site-{n}-{i:03}' for i in range(n, 0, -1)]


def digest(obj):
    raw = json.dumps(obj, sort_keys=True, separators=(',', ':')).encode()
    return urlsafe_b64encode(sha256(raw).digest()).rstrip(b'=').decode()


def body_check(raw, n, reset=True):
    data = json.loads(raw)
    check(set(data)=={'reset','order','upserts','more','nextCursor','asOf','snapshot'}, 'Window form changed')
    check(data['order']==ids(n)[:10] and data['reset']==reset and data['more']==(n>10), 'Window ownership/order/reset')
    check(bool(data['nextCursor'])==(n>10) and datetime.fromisoformat(data['asOf']).year>=2026, 'Window cutoff/cursor')
    return data


def qualify(rig, env):
    secret = env['SECRET_KEY']
    principal = jwt_for(secret, 'initial', 35)
    scope_sign = URLSafeTimedSerializer(secret, salt='fastpath-operator-window-v2')
    cursor_sign = URLSafeTimedSerializer(secret, salt='fastpath-queue-v1')
    results = {}
    with ExitStack() as stack:
        ports = {a:stack.enter_context(worker(rig, env, a, True))[0] for a in ARMS}
        def poll(arm, auth, snap=None, path=CHANGES):
            code, raw, _, trace, policy = http(ports[arm], auth, path, {'snapshot':snap})
            check(policy=='private, no-store', 'Refresh cache policy')
            return code, raw, tuple(map(int,trace.split(',')))
        def page(arm, auth, snap, n, expect_issue=0, reset=True, path=CHANGES):
            code, raw, trace = poll(arm, auth, snap, path)
            check(code == 200 and trace==(1,expect_issue,min(n,10)), f'{arm} read/cursor/site JSON count {trace}')
            return body_check(raw,n,reset)
        samples = {}
        for n in SIZES:
            for a in ARMS:
                auth = jwt_for(secret,0,n)
                val = page(a,auth,None,n,int(n>10))
                data = scope_sign.loads(val['snapshot'])
                check(data[1]==[digest(dict(row,siteVersion='v1')) for row in val['upserts']],
                      'Site JSON provider fingerprint lost')
                check(all(row['customer']==f'site-{n}' for row in val['upserts']), 'Foreign upsert')
                if n>10:
                    dec = cursor_sign.loads(val['nextCursor'])
                    check(dec[1:]==[val['asOf'],val['upserts'][-1]['lastReceiveTime'],val['order'][-1]],'Cursor payload')
                else:
                    dec = None
                normalized = [val['upserts'], data, dec[0] if dec else None]
                check(samples.setdefault(n,normalized)==normalized,'Cross-wheel output differs')
                other = ARMS[1-ARMS.index(a)]
                code, raw, trace = poll(other,auth,val['snapshot'])
                check((code,raw,trace)==(204,b'',(1,int(other=='control' and n>10),min(n,10))), 'Quiet/read counter')
                if n>10:
                    query = '/alerts/queue?' + urlencode({'cursor':val['nextCursor'],'as-of':val['asOf'],'page-size':10})
                    code, raw, _, _, _ = http(ports[other],auth,query)
                    check(code==200 and [r['id'] for r in json.loads(raw)['alerts']]==ids(n)[10:20],
                          'Cross-wheel continuation changed')
                    for wrong in (jwt_for(secret,1,n),jwt_for(secret,0,1)):
                        check(http(ports[other],wrong,query)[0]==400,'Wrong login/tenant accepted cursor')
        for a in ARMS:
            first = page(a,principal,None,35,1)
            prior = scope_sign.loads(first['snapshot'])
            with patch.object(TimestampSigner,'get_timestamp',return_value=int(time.time())-330):
                expired = scope_sign.dumps(prior)
            for token in (expired,first['snapshot']+'.a', 'garbled'):
                page(a,principal,token,35,1)
            page(a,jwt_for(secret,'changed',35),first['snapshot'],35,1)
            page(a,jwt_for(secret,'initial',1),first['snapshot'],1)
            page(a,principal,first['snapshot'],35,1,path=CHANGES+'?severity=major')
            # write:alerts includes read:alerts but changes the signed scope, so it must reset.
            page(a,jwt_for(secret,'initial',35,'write:alerts'),first['snapshot'],35,1)
            for cred, code in [('',401),(jwt_for(secret,'initial',35,'read:heartbeats'),403)]:
                status,_,trace = poll(a,cred,first['snapshot'])
                check(status==code and trace==(0,0,0),f'Expected denial {code}, received {status} with {trace}')
            first10 = page(a,jwt_for(secret,0,10),None,10)
            execute(env['DATABASE_URL'], """INSERT INTO alerts(id,resource,event,environment,severity,status,customer,last_receive_time)
                 VALUES ('eleventh-hidden','probe','More','Production','major','open','site-10','2019-01-01')""")
            code,raw,trace = poll(a,jwt_for(secret,0,10),first10['snapshot'])
            val=json.loads(raw)
            check(code==200 and trace==(1,1,10) and val['order']==first10['order'] and val['more'] and
                  not val['reset'] and val['upserts']==[], 'Lookahead-only change')
            execute(env['DATABASE_URL'], "DELETE FROM alerts WHERE id='eleventh-hidden'")
            execute(env['DATABASE_URL'], "UPDATE alerts SET status='ack' WHERE id='site-35-035'")
            val=page(a,principal,first['snapshot'],35,1,reset=False)
            check([r['status'] for r in val['upserts']]==['ack'], 'Committed writer state missing')
            execute(env['DATABASE_URL'], "UPDATE alerts SET status='open' WHERE id='site-35-035'")
            results[a]={'row_counts':list(SIZES), 'permission_denial_codes':[401,403],
                'hash_provider':'siteVersion-v1', 'correct':True}
    return results


def process_cpu(proc):
    parent=proc.pid
    children=Path(f'/proc/{parent}/task/{parent}/children').read_text().split()
    check(len(children)==2,'Expected exactly two WSGI workers')
    def ticks(pid):
        rest=Path(f'/proc/{pid}/stat').read_text().split(') ',1)[1].split()
        return int(rest[11])+int(rest[12])
    return {pid:ticks(pid) for pid in children}


def sessions(port, secret):
    headers = {n:[jwt_for(secret,k,n) for k in range(DESKS)] for n in SIZES}
    def snapshots(n):
        return [body_check(http(port,auth,body={})[1],n)['snapshot'] for auth in headers[n]]
    return headers, {n:snapshots(n) for n in SIZES}


def measure(port, proc, mode, auth, snaps):
    n = int(''.join(ch for ch in mode if ch.isdigit()))
    wanted = 204 if mode.startswith('quiet') else 200
    def lane(k):
        rows = []
        for slot in range(SLOTS):
            scheduled = epoch+(slot+k/DESKS)*PERIOD
            time.sleep(max(0,scheduled-time.monotonic()))
            begin=time.monotonic()
            body={} if mode.startswith('full') else {'snapshot':snaps[k]}
            code,raw,us,_,policy=http(port,auth[k],body=body)
            check(code==wanted and policy=='private, no-store', f'{mode} status/cache {code}')
            if code==204:
                check(raw==b'','Quiet window returned a body')
            else:
                data=body_check(raw,n,mode.startswith('full'))
                expected=ids(n)[:10] if mode.startswith('full') else [ids(n)[0]]
                check([row['id'] for row in data['upserts']]==expected,'Delta/full upserts differ')
            rows.append((us,len(raw),int(max(0,begin-scheduled)*1e6)))
        return rows
    epoch=time.monotonic()+.08
    before=process_cpu(proc)
    with ThreadPoolExecutor(max_workers=DESKS) as threads:
        rows=[row for block in threads.map(lane,range(DESKS)) for row in block]
    after=process_cpu(proc)
    check(before.keys()==after.keys(),'Worker restarted')
    cpu_ms=1000*sum(after[pid]-t for pid,t in before.items())/os.sysconf('SC_CLK_TCK')
    return dict(samples_us=[r[0] for r in rows], bytes=sum(r[1] for r in rows),
                start_lag_us=[r[2] for r in rows], worker_cpu_ms=cpu_ms,
                elapsed_s=round(time.monotonic()-epoch,4),status=wanted,offers=len(rows))


def main(rig, control, candidate):
    conf=rig/'conf.py'
    conf.write_text("AUTH_REQUIRED=True\nALLOW_READONLY=False\nDATABASE_RAISE_ON_ERROR=True\nDEBUG=False\n"
        "FASTPATH_OPERATOR_CONSOLE=True\nCUSTOMER_VIEWS=True\nFASTPATH_POOL_SIZE=2\n"
        f"OAUTH2_CLIENT_ID={AUD!r}\nADMIN_USERS=['admin@example.invalid']\n")
    shutil.copyfile(HERE/'worker.py',rig/'quiet_worker.py')
    env=dict(os.environ,ALERTA_SVR_CONF_FILE=str(conf),SECRET_KEY=secrets.token_hex(32),DATABASE_URL=db_url('windows',rig))
    wheels={a:sha256(next((rig/a/'wheels').glob('*.whl')).read_bytes()).hexdigest() for a in ARMS}
    with cluster(rig,env) as pg:
        seed(rig,env)
        correctness=qualify(rig,env)
        rounds=[]
        with ExitStack() as running:
            servers={a:running.enter_context(worker(rig,env,a,False)) for a in ARMS}
            auth,old=sessions(servers['control'][0],env['SECRET_KEY'])
            execute(env['DATABASE_URL'],"UPDATE alerts SET status='ack' WHERE id='site-35-035'")
            _,current=sessions(servers['candidate'][0],env['SECRET_KEY'])
            for rep in range(4):
                modes=MODES if rep%2==0 else tuple(reversed(MODES))
                for i,mode in enumerate(modes):
                    arms=ARMS if (i+rep//2)%2==0 else ARMS[::-1]
                    n=int(''.join(ch for ch in mode if ch.isdigit()))
                    cell={'round':rep+1,'mode':mode,'order':arms}
                    for a in arms:
                        cell[a]=measure(*servers[a],mode,auth[n],old[n] if mode.startswith('delta') else current[n])
                    rounds.append(cell)
                print('Completed paired round',rep+1,file=sys.stderr,flush=True)
    return dict(source={'control':control,'candidate':candidate},harness=command(['git','rev-parse','HEAD'],env,HERE),
                wheels=wheels,postgres=pg,affinity=len(os.sched_getaffinity(0)),clock_ticks=os.sysconf('SC_CLK_TCK'),
                desks=DESKS,period_s=PERIOD,slots_per_desk=SLOTS,background_rows=100000,
                correctness=correctness,rounds=rounds)


if __name__=='__main__':
    print(json.dumps(main(Path(sys.argv[1]),sys.argv[2],sys.argv[3]),separators=(',',':')))
