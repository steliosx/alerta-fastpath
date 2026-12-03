"""Compare stock and Fastpath on mixed desk and sender operations with explicit offer accounting."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'bench'))
from operator_shift import alert, request, stable_id
from pool_matrix import DB_PORT, POOL_PORT, command, daemon, db_url, matrix, wait_ready

STOCK = 'ed6795f5515b4aee264535214e05400fa332f0e1'
FASTPATH = '51730b84031ffa70b50823f72899da8632665638'
ARMS = ('stock', 'stock_index', 'stock_pgb', 'fastpath_pgb', 'fastpath_native', 'fastpath_queue')
LANES = ('east_queue', 'west_queue', 'east_detail', 'ack_readback', 'sender_0', 'sender_1', 'sender_2', 'sender_3')
APP_CONFIG = """
import os
import sys
from pathlib import Path
import alerta

def create_app():
    if not Path(alerta.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()):
        raise RuntimeError('Expected the installed wheel')
    if os.environ['API_KIND'] == 'stock':
        from alerta.app import create_app as factory
    else:
        from alerta.fastpath import create_app as factory
    app = factory()
    if not app.config['CUSTOMER_VIEWS'] or not app.config['AUTH_REQUIRED']:
        raise RuntimeError('Authorization configuration drifted')
    if app.config['PLUGINS'] != ['remote_ip','reject','heartbeat','blackout','forwarder']:
        raise RuntimeError('The two arms must run the same built-in plugin chain')
    if os.environ['API_KIND'] == 'fastpath':
        if 'PAIR_COUNTS' in os.environ and bool(app.config.get('FASTPATH_PAIRED_COUNTS')) != (os.environ['PAIR_COUNTS']=='on'):
            raise RuntimeError('Incorrect count implementation')
        pool = app.extensions['alerta.postgres'].pool
        if (pool.size if pool else 0) != int(os.environ['LAB_POOL_SIZE']):
            raise RuntimeError('Unexpected native connection budget')
    if os.environ.get('LAB_READY_DIRECTORY'):
        Path(os.environ['LAB_READY_DIRECTORY'], str(os.getpid())).touch(exist_ok=False)
    return app
"""


def ensure(test, text):
    if not test:
        raise RuntimeError(text)


@contextmanager
def worker(arm, lab, env, rig, key, cmd, *, processes=1, threads=8, observe=False):
    kind = 'stock' if arm.startswith('stock') else 'fastpath'
    use_pgb = arm.endswith('_pgb')
    with ExitStack() as stack:
        if use_pgb:
            proc = stack.enter_context(daemon(['pgbouncer', str(lab/'bouncer.ini')], env, lab, lab/'pgb.log'))
            wait_ready(proc, lambda: cmd('psql','-XAt','-p',POOL_PORT,'-d','sample','-c','SELECT 1') == '1')
        sock = stack.enter_context(socket.socket())
        sock.bind(('127.0.0.1', 0))
        sock.listen(64)
        port = sock.getsockname()[1]
        config = dict(env, API_KIND=kind, LAB_POOL_SIZE=str(threads) if arm in ('fastpath_native','fastpath_queue') else '0',
                      DATABASE_URL=db_url('sample', lab, POOL_PORT if use_pgb else DB_PORT))
        if observe:
            ready = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=lab)))
            config['LAB_READY_DIRECTORY'] = str(ready)
        args=[str(rig/kind/'venv/bin/gunicorn'), '--worker-class','gthread','--workers',str(processes),'--threads',str(threads),
              '--bind', f'fd://{sock.fileno()}', 'installed_app:create_app()']
        proc = stack.enter_context(daemon(args,config,lab,lab/'wsgi.log',(sock.fileno(),)))
        try:
            wait_ready(proc,lambda: request(port,key,'GET','/alerts/count')[0]==200)
        except Exception:
            # Application logs may contain credentials. Report only exception class names.
            matches=re.findall(r'^(?:[\w.]+\.)?(\w*(?:Error|Exception)):',(lab/'wsgi.log').read_text(),re.M)
            raise RuntimeError('Worker failed readiness: '+','.join(matches[-3:])) from None
        if observe:
            wait_ready(proc, lambda: len(list(ready.iterdir())) == processes)
            pids = sorted(int(path.name) for path in ready.iterdir())
            yield port, pids
            ensure(set(pids) == {int(path.name) for path in ready.iterdir()}, 'A Gunicorn worker restarted')
        else:
            yield port


def seed(lab, env, cmd, sql, rig):
    config=lab/'conf.py'
    config.write_text(config.read_text()+"\nCUSTOMER_VIEWS=True\nFWD_DESTINATIONS=[]\nBASE_URL='https://shift.invalid'\n")
    (lab/'installed_app.py').write_text(APP_CONFIG)
    # The helper originally seeds one ID-pattern index. Begin from upstream DDL.
    sql('seed',"""DROP INDEX alerts_id_pattern;
        UPDATE alerts SET customer=CASE WHEN substring(resource from 6)::integer%4=0 THEN 'ops'
                           WHEN substring(resource from 6)::integer%4=2 THEN 'west' ELSE 'east' END;
        VACUUM ANALYZE alerts;""")
    keys={}
    for lane in (*LANES,'monitor'):
        tenant='sender' if lane.startswith('sender') else 'ops' if lane=='ack_readback' else lane.split('_')[0]
        key=command([str(rig/'fastpath/venv/bin/alertad'),'key','--force','--username','bench@example.invalid',
                     '--scope','read:alerts','--scope','write:alerts','--customer',tenant,'--duration','14400'],
                    dict(env,DATABASE_URL=db_url('seed',lab)),lab)
        ensure(re.fullmatch(r'[\w-]{40}',key) and key not in keys.values(),'Disposable scoped key creation failed')
        keys[lane]=key
    expected={role:sql('seed',f"SELECT id FROM alerts WHERE customer='{role}' ORDER BY last_receive_time DESC,id DESC LIMIT 10").splitlines()
              for role in ('east','west')}
    targets=sql('seed',"SELECT id FROM alerts WHERE customer='ops' ORDER BY id LIMIT 2000").splitlines()
    return keys,expected,targets


def summary(values):
    return {p:round(sorted(values)[math.ceil(f*len(values))-1],3) for p,f in
            (('p50',.50),('p95',.95),('p99',.99))} if values else {}


def timed_lane(lane, start, duration, rate, port, key, queue, expected, targets, case_id):
    i = LANES.index(lane)
    offered = len(range(i,duration*rate,len(LANES)))
    phase_key=lane+'-'+case_id
    resource='shift-load-'+lane
    parent=stable_id('parent-'+phase_key)
    arrivals=[]
    ack_ids=[]
    receipt_ids=[]
    jobs=0
    if lane.startswith('sender'):
        code, body=request(port,key,'POST','/alert',alert(resource,parent))
        ensure(code==201 and body['alert']['id']==parent and body['alert']['customer']=='sender','Sender warm-up failed')
    for slot in range(offered):
        due = start + (i+slot*len(LANES))/rate
        now=time.monotonic()
        if now >= due+len(LANES)/rate:
            continue
        time.sleep(max(0,due-now))
        begin=time.monotonic()
        if begin >= due+len(LANES)/rate:
            continue
        if lane.endswith('_queue'):
            tenant=lane.split('_')[0]
            url=('/alerts/queue?page-size=10' if queue else '/alerts?page-size=10&sort-by=lastReceiveTime')
            code,data=request(port,key,'GET',url)
            rows=data.get('alerts',[])
            ensure(code==200 and [r['id'] for r in rows]==expected[tenant] and all(r['customer']==tenant for r in rows),
                   'Wrong authorized queue membership or order')
            if not queue and os.environ.get('CHECK_LEGACY_TOTALS'):
                # These scopes have stable membership throughout the mixed load. SQL seed construction
                # assigns all multiples of 100 to a different tenant and all other rows are normal.
                rows_expected = int(os.environ['CHECK_LEGACY_TOTALS']) // (2 if tenant=='east' else 4)
                ensure(data['total']==rows_expected and data['severityCounts']=={'normal':rows_expected}
                       and data['statusCounts']=={'open':rows_expected} and data['pages']==(rows_expected+9)//10
                       and data['more'] is True, 'Public list counts or pagination changed')
        elif lane=='east_detail':
            ident=expected['east'][slot%10]
            code,data=request(port,key,'GET','/alert/'+ident)
            ensure(code==200 and (data['alert']['id'],data['alert']['customer'])==(ident,'east'),'Wrong scoped detail')
        elif lane=='ack_readback':
            ident=targets[slot]
            code,data=request(port,key,'PUT','/alert/'+ident+'/action',{'action':'ack','text':'slo-fixture'})
            ensure(code==200 and data.get('status')=='ok','Operator ACK failed')
            code,data=request(port,key,'GET','/alert/'+ident)
            ensure(code==200 and (data['alert']['id'],data['alert']['customer'],data['alert']['status'])==(ident,'ops','ack'),
                   'ACK readback did not see the committed mutation')
            ack_ids.append(ident)
        else:
            rid=stable_id(f'{phase_key}-{slot}')
            code,data=request(port,key,'POST','/alert',alert(resource,rid))
            a=data.get('alert',{})
            ensure(code==201 and (a.get('id'),a.get('lastReceiveId'),a.get('duplicateCount'),a.get('customer'))
                   ==(parent,rid,jobs+1,'sender') and a.get('repeat') is True,'Duplicate receipt failed validation')
            receipt_ids.append(rid)
        ended=time.monotonic()
        arrivals.append([slot,round((ended-due)*1000,3),round((ended-begin)*1000,3)])
        jobs+=1
    return dict(offered=offered,completed=jobs,missed=offered-jobs,offer_to_result_ms=summary([a[1] for a in arrivals]),
                service_ms=summary([a[2] for a in arrivals]),samples=arrivals),ack_ids,receipt_ids,parent


def phase(arm, rate, duration, rep, lab, env, cmd, sql, rig, keys, expected, targets,
          *, pilot_layout=False, processes=1, threads=8, monitor=False, sustained=False):
    cmd('createdb','-T','seed','sample')
    try:
        if arm!='stock':
            sql('sample','CREATE INDEX alerts_id_pattern ON alerts(id text_pattern_ops)')
        if arm=='fastpath_queue' or pilot_layout:
            sql('sample','CREATE INDEX queue_tenant_order ON alerts(customer,last_receive_time DESC,id DESC)')
        if pilot_layout:
            sql('sample','CREATE INDEX count_cover ON alerts(customer,status,severity) INCLUDE(last_receive_time);'
                         'CREATE INDEX list_order ON alerts(last_receive_time DESC,id)')
        sql('sample','VACUUM ANALYZE alerts')
        sql('sample','CHECKPOINT')
        observed = {}
        with worker(arm,lab,env,rig,keys['east_queue'],cmd,processes=processes,threads=threads,observe=monitor) as workers:
            port, pids = workers if monitor else (workers, [])
            ensure(request(port,keys['west_queue'],'GET','/alert/'+expected['east'][0])[0]==404,'Foreign alert was visible')
            if sustained:
                sql('sample','SELECT pg_stat_statements_reset()')
            if monitor:
                from duplicates import worker_resources
                from live_counts import concurrent_sessions
                from threading import Event
                before = worker_resources(pids)
                sessions_before = int(sql('sample',"SELECT sessions FROM pg_stat_database WHERE datname='sample'"))
                wal_before = sql('sample','SELECT pg_current_wal_insert_lsn()')
            start=time.monotonic()+1
            with ThreadPoolExecutor(max_workers=len(LANES)+int(monitor)) as pool:
                if monitor:
                    stop = Event()
                    if sustained:
                        from sustained_probes import sample_resources
                        watch = pool.submit(sample_resources,lab,env,stop,pids,start)
                    else:
                        watch = pool.submit(concurrent_sessions,lab,env,stop)
                try:
                    fut={lane:pool.submit(timed_lane,lane,start,duration,rate,port,keys[lane],arm=='fastpath_queue',expected,
                                          targets,f'{rep}-{rate}') for lane in LANES}
                    results={lane:f.result() for lane,f in fut.items()}
                    elapsed=time.monotonic()-start
                finally:
                    if monitor:
                        stop.set()
                if monitor:
                    samples = watch.result()
                    ensure(bool(samples), 'No database concurrency observations')
                    after = worker_resources(pids)
                    wal = int(sql('sample', f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{wal_before}')::bigint"))
                    sessions_after = int(sql('sample',"SELECT sessions FROM pg_stat_database WHERE datname='sample'"))
                    observed = {'pg_samples': samples, 'added_db_sessions_including_observer_commands':sessions_after-sessions_before,
                                'wal_bytes':wal, 'worker_cpu_s':sum(after[p][0]-before[p][0] for p in pids)/os.sysconf('SC_CLK_TCK'),
                                'worker_pss_kib':sum(after[p][1] for p in pids)}
        if sustained:
            from sustained_probes import count_signatures, verify_signatures
            observed['count_signatures'] = count_signatures(sql)
            verify_signatures(observed['count_signatures'], arm, results)
        ack_ids=results['ack_readback'][1]
        persisted=sql('sample',"""SELECT a.id,count(*) FROM alerts a CROSS JOIN LATERAL unnest(a.history) h
                    WHERE a.customer='ops' AND a.status='ack' AND h.status='ack' AND h.text='slo-fixture'
                    GROUP BY a.id ORDER BY a.id""").splitlines()
        ensure(sorted(i+'|1' for i in ack_ids)==persisted,'ACK history differs from the confirmed IDs')
        stored=sql('sample',"""SELECT resource,id,duplicate_count,last_receive_id FROM alerts
                          WHERE customer='sender' ORDER BY resource""").splitlines()
        expected_stored=[]
        for lane in LANES:
            if lane.startswith('sender'):
                _,_,ids,parent=results[lane]
                ensure(ids and len(ids)==len(set(ids)),'A sender made no distinct confirmed progress')
                expected_stored.append('|'.join(['shift-load-'+lane,parent,str(len(ids)),ids[-1]]))
        ensure(sorted(expected_stored)==stored,'Sender SQL reconciliation differs from the receipt stream')
        if sustained:
            ensure(len(ack_ids)==len(set(ack_ids)), 'A desk acknowledgement target was reused')
            observed['reconciliation'] = {'sender_rows':stored, 'ack_fingerprint':sha256(
                '\n'.join(persisted).encode()).hexdigest(), 'ack_target_count':len(ack_ids),
                'read_targets':expected}
        return {'arm':arm,'operations_per_second_offered':rate,'repetition':rep,'seconds_observed':round(elapsed,3),
                'observed':observed,'lanes':{l:r[0] for l,r in results.items()},'verified_ack_histories':len(ack_ids),
                'verified_sender_receipts':sum(len(r[2]) for r in results.values()),'foreign_control_http':404}
    finally:
        cmd('dropdb','sample')


def run(args, lab, env, unused_key, cmd, sql, base, source):
    keys,expected,targets=seed(lab,env,cmd,sql,args.rig)
    result=[]
    orders=[ARMS,ARMS[2:]+ARMS[:2],tuple(reversed(ARMS))]
    for rep in range(args.repeats):
        for rate in ((8,) if args.smoke else ((16,48,96) if rep%2==0 else (96,48,16))):
            for arm in orders[rep]:
                data=phase(arm,rate,args.seconds,rep,lab,env,cmd,sql,args.rig,keys,expected,targets)
                result.append(data)
                print(f'Qualified {arm} at {rate}/s, repeat {rep+1}.',file=sys.stderr,flush=True)
    wheels={}
    for kind in ('fastpath','stock'):
        whl,=(args.rig/kind/'wheels').glob('*.whl')
        wheels[kind]={'filename':whl.name,'sha256':sha256(whl.read_bytes()).hexdigest()}
    return {'driver':source,'fastpath':FASTPATH,'stock':base,'wheels':wheels,'postgres':cmd('postgres','--version'),
            'sample_columns':['offered_slot','offer_to_result_ms','service_ms'],'workers':1,'threads':8,
            'seed_rows':args.rows,'seconds_per_phase':args.seconds,'offers_model':'8 independent lanes; one outstanding operation per lane',
            'roles':list(LANES),'runs':result}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',required=True,action='store_true')
    p.add_argument('--rig',required=True,type=Path)
    p.add_argument('--smoke',action='store_true')
    args=p.parse_args()
    args.rows,args.seconds,args.repeats=(1000,4,1) if args.smoke else (100000,24,3)
    with tempfile.TemporaryDirectory(prefix='fp-stock-shift-') as directory:
        print(json.dumps(matrix(Path(directory),args,experiment=lambda *v:run(args,*v),baseline=STOCK),separators=(',',':')))
