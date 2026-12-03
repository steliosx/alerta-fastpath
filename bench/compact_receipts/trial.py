"""Measure full and minimal authoritative receiver responses from an installed wheel."""

import argparse
from contextlib import closing, contextmanager
import gzip
import hashlib
from http.client import HTTPConnection
from importlib import metadata
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
from statistics import median
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode

import psycopg2

BENCH = Path(__file__).resolve().parents[1]
sys.path.append(str(BENCH))
from essential_receivers import PROFILE, tls_sink
from pool_matrix import command, daemon, wait_ready
from site_placement import delayed_pg_socket

N = 24
KIB_S = 256
RTT_MS = 50
USER = 'receiver@example.invalid'
LINKS = {'local_identity': ('local', 'identity'), 'wan_identity': ('wan', 'identity'),
         'wan_gzip': ('wan', 'gzip')}


def require(value, what):
    if not value:
        raise RuntimeError(what)


def sql(url, query, args=()):
    with closing(psycopg2.connect(url)) as conn, conn, conn.cursor() as cur:
        cur.execute(query, args)
        return cur.fetchall() if cur.description else []


def packet(route, resource, seq=0):
    if route == 'generic':
        return '/webhooks/generic/veeam', {'alarm':'Backup', 'state':'Error', 'object':{'name':resource}}
    return '/webhooks/zabbix', {'host':resource, 'trigger_id':'7', 'event_id':str(10000 + seq),
                               'event_value':1, 'event_nseverity':5}


def http(port, path, key=None, *, body=None, method='POST', prefer=None, encoding='identity'):
    headers = {'Content-Type':'application/json', 'Accept-Encoding':encoding}
    if key is not None:
        headers['Authorization'] = 'Key ' + key
    if prefer is not None:
        headers['Prefer'] = prefer
    encoded = json.dumps(body).encode() if body is not None else None
    conn = HTTPConnection('127.0.0.1', port, timeout=8)
    try:
        start = time.perf_counter()
        conn.request(method, path, body=encoded, headers=headers)
        response = conn.getresponse()
        raw = response.read()
        elapsed = time.perf_counter() - start
        meta = {k.lower(): v for k, v in response.getheaders()}
        content = gzip.decompress(raw) if meta.get('content-encoding') == 'gzip' else raw
        obj = json.loads(content) if 'json' in meta.get('content-type','') else None
        return response.status, obj, meta, len(raw), elapsed
    finally:
        conn.close()


def calibrate(ports):
    result = {}
    for name, port in ports.items():
        measures = {}
        for size in (1, 262144):
            elapsed = []
            for _ in range(3):
                code, _, _, actual_size, seconds = http(port, f'/_qualification_calibrate/{size}', method='GET')
                require(code == 200 and actual_size == size, 'invalid calibration response')
                elapsed.append(seconds)
            measures[str(size)] = elapsed
        bandwidth = 256 / (median(measures['262144']) - median(measures['1'])) if name == 'wan' else None
        result[name] = dict(seconds=measures, downstream_kib_s=bandwidth)
    delta = 1000 * (median(result['wan']['seconds']['1']) - median(result['local']['seconds']['1']))
    require(abs(delta-RTT_MS) < 12 and abs(result['wan']['downstream_kib_s']-KIB_S) < KIB_S*.12,
            f'WAN calibration outside tolerance: {delta:.1f} ms, {result["wan"]["downstream_kib_s"]:.1f} KiB/s')
    return result


def key_for(lab, env, tenant, write):
    flags = ['--scope','read:alerts']
    if write:
        flags += ['--scope','write:webhooks']
    key = command([str(Path(sys.executable).with_name('alertad')),'key','--force','--username',USER,
                   '--customer',tenant,'--duration','3600',*flags], env, lab)
    require(len(key)==40, 'scoped credential bootstrap failed')
    return key


@contextmanager
def app(lab, env):
    shutil.copyfile(BENCH/'compact_receipts'/'worker.py', lab/'receiver_app.py')
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        sock.listen(32)
        port = sock.getsockname()[1]
        cmd = [str(Path(sys.executable).with_name('gunicorn')),'--workers','1','--threads','2',
               '--bind',f'fd://{sock.fileno()}','receiver_app:application()']
        with daemon(cmd, env, lab, lab/'private-worker.log', (sock.fileno(),)) as process:
            wait_ready(process, lambda: http(port,'/management/gtg',method='GET')[0]==200)
            with delayed_pg_socket(('127.0.0.1', port),RTT_MS,downstream_kib_s=KIB_S) as wan:
                yield {'local':port, 'wan':wan}


def record(url, ident):
    return sql(url, """SELECT id,customer,duplicate_count,last_receive_id,cardinality(history),
        encode(sha256(array_send(history)), 'hex'), encode(sha256(convert_to(row_to_json(a)::text, 'UTF8')), 'hex')
        FROM alerts a WHERE id=%s""",(ident,))[0]


def seed(url, port, keys, route, depth, label):
    ids = {}
    path, body = packet(route, label)
    for tenant in ('east','west'):
        code, event, _, _, _ = http(port,path,keys[tenant],body=body)
        require(code==201 and event['alert']['customer']==tenant, 'scoped receiver seed failed')
        ids[tenant] = event['id']
    require(ids['east'] != ids['west'], 'tenants share a parent')
    sql(url,"""UPDATE alerts SET history=ARRAY(SELECT ROW(md5('entry-'||j),event,severity,status,value,
        md5('msg-'||j)||md5('second-'||j),'status',timestamp '2026-01-01' - j*interval '1 second',
        'bench',timeout)::history FROM generate_series(1,%s) j ORDER BY j) WHERE id=%s""",(depth,ids['east']))
    return ids


def series(url, ports, keys, sinks, trace, arm, rep, route, depth, link, preference):
    label = f'{rep}-{route}-{depth}-{link}-{preference}'
    ids = seed(url,ports['local'],keys,route,depth,label)
    path, _ = packet(route,label)
    source, encoding = LINKS[link]
    expected_compact = arm=='candidate' and preference=='minimal'
    east_before = record(url,ids['east'])
    west_before = record(url,ids['west'])
    east_count, west_count = len(sinks['east']), len(sinks['west'])
    audit_start = trace.stat().st_size
    timings, sizes, encodings = [], [], set()
    for i in range(N):
        _, event = packet(route,label,i+1)
        code, reply, headers, nbytes, seconds = http(ports[source],path,keys['east'],body=event,
                prefer='return=minimal' if preference=='minimal' else None,encoding=encoding)
        require(code==201 and reply['status']=='ok' and reply['id']==ids['east'], f'{label} wrong receipt')
        require('no-store' in headers['cache-control'].lower(), 'unexpected cache policy')
        vary = {field.strip().lower() for field in headers.get('vary','').split(',')}
        require(('prefer' in vary)==(arm=='candidate'), 'incorrect Vary: Prefer')
        require((headers.get('preference-applied')=='return=minimal')==expected_compact, 'incorrect applied header')
        if expected_compact:
            require(set(reply)=={'status','id'}, 'compact shape includes extra fields')
        else:
            alert = reply['alert']
            require(alert['customer']=='east' and alert['duplicateCount']==i+1 and len(alert['history'])==depth
                    and alert['lastReceiveId']==sinks['east'][-1][0]['lastReceiveId'], 'incorrect full receipt')
        sizes.append(nbytes)
        timings.append(seconds)
        encodings.add(headers.get('content-encoding','identity'))
    require(len(encodings)==1, 'wire encoding changed within a series')
    after = record(url,ids['east'])
    require(after[:3]==(ids['east'],'east',N) and east_before[4:6]==after[4:6] and after[4]==depth
            and west_before==record(url,ids['west']), 'two-tenant SQL ledger failed')
    require(http(ports['local'],'/alert/'+ids['east'],keys['west'],method='GET')[0]==404, 'foreign parent read exposed')
    emitted = [s[0] for s in sinks['east'][east_count:]]
    require(len(emitted)==N and len(sinks['west'])==west_count, 'TLS callback count differs')
    require(all((e['id'],e['resource'],e['customer'],e['duplicateCount'])==(ids['east'],label,'east',i+1)
                for i,e in enumerate(emitted)), 'TLS order, tenant or parent differs')
    receipts = [e['lastReceiveId'] for e in emitted]
    require(len(set(receipts))==N and receipts[-1]==after[3], 'TLS receipt IDs or last stored ID differ')
    with trace.open() as f:
        f.seek(audit_start)
        audit = [json.loads(line) for line in f]
    require(audit==[['webhook-received',USER,['east'],ids['east']]]*N, 'write audit diverged')
    return dict(repeat=rep,route=route,depth=depth,link=link,preference=preference,encoding=encodings.pop(),
                body_bytes=sizes,latency_ms=[round(t*1000,3) for t in timings],
                sequential_http_per_second=round(N/sum(timings),3), parent=ids['east'],
                last_receipt=after[3], tls_receipts=receipts,history_sha256=after[5],
                stored_duplicates=after[2],audit_count=len(audit),foreign_identical=True)


def edges(url, port, keys, sinks, trace, arm):
    checks=[]
    suffix = 'edge'
    def test(name, expected, *, body=None, prefer='return=minimal', path=None, method='POST',
             key='east'):
        dest, default = packet('generic',name+'-'+suffix)
        before = {tenant:len(sinks[tenant]) for tenant in sinks}
        row_count = sql(url,'SELECT count(*) FROM alerts')[0][0]
        code,reply,headers,_,_ = http(port,path or dest,keys.get(key),body=default if body is None else body,
                                       prefer=prefer,method=method)
        require(code==expected,f'{name}: expected {expected} vs {code}, {reply!r}')
        delta = sql(url,'SELECT count(*) FROM alerts')[0][0]-row_count
        received = {tenant:len(sinks[tenant])-before[tenant] for tenant in sinks}
        prefix=headers.get('x-fastpath-completed-items')
        applied=headers.get('preference-applied')
        checks.append(dict(name=name,http=code,keys=sorted(reply) if reply else [],new_parents=delta,
                           tls=received,completed_items=prefix,preference_applied=applied))
        return reply,applied,prefix,delta,received
    for label,header in [('absent',None),('representation','return=representation'),
                         ('conflicting','return=minimal, return=representation'),('quoted-other','note="x,return=minimal"'),
                         ('quoted-member','"return=minimal"'),('upper-value','return=MINIMAL'),
                         ('unterminated','return="minimal'),('quoted-parameter','note="x;return=minimal"')]:
        reply,applied,_,delta,tls=test(label,201,prefer=header)
        require('alert' in reply and applied is None and delta==1 and tls=={'east':1,'west':0},label)
    reply,applied,_,delta,tls=test('quoted-minimal',201,prefer='wait=2, RETURN = "minimal"')
    require(('alert' not in reply)==(arm=='candidate') and (applied=='return=minimal')==(arm=='candidate')
            and delta==1 and tls['east']==1,'quoted-minimal')
    for label,expected,kw in [('denied',403,{'key':'readonly'}),('anonymous',401,{'key':None}),
                              ('invalid',400,{'body':{'bad':'packet'}}),
                              ('legacy',404,{'path':'/webhooks/pagerduty'}),
                              ('wrong-method',405,{'method':'GET'})]:
        _,applied,_,delta,tls=test(label,expected,**kw)
        require(applied is None and delta==0 and sum(tls.values())==0,label)
    batch=[packet('generic','multi-'+str(i))[1] for i in range(2)]
    reply,applied,prefix,delta,tls=test('multi',201,body=batch)
    require(set(reply)=={'ids','status'} and len(set(reply['ids']))==2 and prefix=='2' and applied is None
            and delta==2 and tls=={'east':2,'west':0}
            and [n[0]['id'] for n in sinks['east'][-2:]]==reply['ids'],'multi-item contract')
    sql(url,"""INSERT INTO blackouts (id, priority, environment, resource, customer, start_time, end_time)
        VALUES ('block',1,'Production','stops-here','east',timezone('utc',now())-interval '1 hour',
        timezone('utc',now())+interval '1 hour')""")
    mixed=[packet('generic',r)[1] for r in ('saved','stops-here','after-stop')]
    reply,applied,prefix,delta,tls=test('partial',202,body=mixed)
    require(reply['status']=='ok' and prefix=='1' and applied is None and delta==1 and tls=={'east':1,'west':0}
            and sql(url,"SELECT resource FROM alerts WHERE resource IN ('saved','stops-here','after-stop')")==[('saved',)],
            'partial prefix and committed rows differ')
    return checks


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--arm',choices=('control','candidate'),required=True)
    p.add_argument('--source',required=True)
    p.add_argument('--wheel',type=Path,required=True)
    p.add_argument('--disposable-local',action='store_true',required=True)
    args=p.parse_args()
    wheel_sha=hashlib.sha256(args.wheel.read_bytes()).hexdigest()
    require(json.loads(metadata.distribution('alerta-fastpath').read_text('direct_url.json'))[
        'archive_info']['hashes']['sha256']==wheel_sha, 'wheel hash differs from installed metadata')
    with tempfile.TemporaryDirectory(prefix='fpreceipt-',dir='/tmp') as directory:
        lab=Path(directory)
        pgport=18551
        url='postgresql:///receipts?'+urlencode(dict(host=str(lab),port=pgport,user='lab'))
        trace=lab/'audit.jsonl'
        env=dict(os.environ,PGUSER='lab',PGHOST=str(lab),PGPORT=str(pgport),DATABASE_URL=url,
                 SECRET_KEY=secrets.token_hex(32),ALERTA_SVR_CONF_FILE=str(lab/'conf.py'),
                 RECEIPT_AUDIT=str(trace),RECEIPT_VENV=sys.prefix)
        env.pop('PYTHONPATH',None)
        def cmd(*args):
            return command(list(args),env,lab)
        config=f"""AUTH_REQUIRED = True
ALLOW_READONLY = False
DATABASE_RAISE_ON_ERROR = True
DEBUG = False
ADMIN_USERS = {[USER]!r}
CUSTOMER_VIEWS = True
ALLOWED_ENVIRONMENTS = ['Production']
DEFAULT_ENVIRONMENT = 'Production'
PLUGINS = ['blackout']
FASTPATH_INBOUND_PROFILES = {PROFILE!r}
FASTPATH_POOL_SIZE = 2
"""
        cmd('initdb','--no-locale','-E','UTF8','-U','lab','--auth-local=trust','--auth-host=reject','-D','pg')
        cmd('pg_ctl','-D','pg','-l','postgres.log','-w','start','-o',f"-h '' -p {pgport} -k {lab}")
        try:
            cmd('createdb','receipts')
            (lab/'conf.py').write_text(config)
            keys={'east':key_for(lab,env,'east',True),'west':key_for(lab,env,'west',True),
                  'readonly':key_for(lab,env,'east',False)}
            dirs={s:lab/s for s in ('east','west')}
            for d in dirs.values(): d.mkdir()
            with tls_sink(dirs['east'],secrets.token_hex(16)) as (east, sends_e), tls_sink(
                    dirs['west'],secrets.token_hex(16)) as (west,sends_w):
                (lab/'conf.py').write_text(config+f"FASTPATH_OUTBOUND_TARGETS = {dict(east=east,west=west)!r}\n")
                with app(lab,env) as ports:
                    link=calibrate(ports)
                    sinks={'east':sends_e,'west':sends_w}
                    edge_results=edges(url,ports['local'],keys,sinks,trace,args.arm)
                    samples=[]
                    shapes=[(r,d,l) for r in ('generic','zabbix') for d in (1,100) for l in LINKS]
                    for rep in (0,1):
                        for route,depth,network in (shapes if not rep else reversed(shapes)):
                            modes=('default','minimal') if (shapes.index((route,depth,network))+rep)%2==0 else ('minimal','default')
                            for pref in modes:
                                samples.append(series(url,ports,keys,sinks,trace,args.arm,rep,route,depth,network,pref))
                    all_receipts=[r[0]['lastReceiveId'] for s in sinks.values() for r in s]
                    require(len(set(all_receipts))==len(all_receipts),'cross-group duplicate TLS receipt')
                    counts={tenant:len(s) for tenant,s in sinks.items()}
            pg=sql(url,'SHOW server_version')[0][0]
        finally:
            cmd('pg_ctl','-D','pg','-m','fast','-w','stop')
    print(json.dumps(dict(arm=args.arm,source=args.source,wheel_sha256=wheel_sha,postgres=pg,
        gunicorn=metadata.version('gunicorn'),n=N,rtt_ms=RTT_MS,downstream_kib_s=KIB_S,
        calibration=link,edges=edge_results,confirmed_tls=counts,samples=samples)))


if __name__=='__main__':
    main()
