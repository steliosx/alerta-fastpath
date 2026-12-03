"""Matched PostgreSQL connection budgets for two app processes with uneven demand."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
import itertools
import json
from pathlib import Path
import re
import sys
import tempfile
from threading import Event
import time

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
from run import FASTPATH, LANES, POOL_PORT, STOCK, daemon, db_url, ensure, matrix, request, seed, timed_lane, wait_ready, worker


def watch_backends(lab, env, stop):
    readings = []
    with closing(psycopg2.connect(db_url('postgres', lab), user=env['PGUSER'], password=env['PGPASSWORD'])) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            while not stop.is_set():
                cur.execute("""SELECT count(*), count(*) FILTER (WHERE state='active')
                               FROM pg_stat_activity WHERE datname='sample' AND backend_type='client backend'""")
                readings.append(cur.fetchone())
                stop.wait(.1)
    return readings


def measure(args, lab, env, cmd, sql, keys, expected, targets, spec, rep):
    arm, budget, distribution, rate = spec
    cmd('createdb', '-T', 'seed', 'sample')
    try:
        sql('sample', 'CREATE INDEX alerts_id_pattern ON alerts(id text_pattern_ops); VACUUM ANALYZE alerts')
        with ExitStack() as server:
            if arm == 'fastpath_pgb':
                content = (lab/'bouncer.ini').read_text()
                content = re.sub(r'^(default_pool_size|max_db_connections) = 8$', lambda m: m[1]+' = '+str(budget), content, flags=re.M)
                ensure(all(f'{name} = {budget}' in content.splitlines() for name in ('default_pool_size','max_db_connections')), 'Budget differs')
                cfg = lab/'two-site-bouncer.ini'
                cfg.write_text(content)
                proxy = server.enter_context(daemon(['pgbouncer',str(cfg)],env,lab,lab/'two-site-bouncer.log'))
                wait_ready(proxy,lambda: cmd('psql','-XAt','-p',POOL_PORT,'-d','sample','-c','SELECT 1')=='1')
            ports=[]
            for i in range(2):
                port, pids = server.enter_context(worker(arm, lab, env, args.rig, keys['east_queue'], cmd,
                        observe=True, threads=8, native_slots=budget//2, shared_proxy=True, label=f'site-{i}'))
                ensure(len(pids)==1,'Expected one WSGI worker at each site')
                ensure(request(port,keys['west_queue'],'GET','/alert/'+expected['east'][0])[0]==404,'Tenant control failed')
                ports.append(port)
            stop = Event()
            routed = {}
            started=time.monotonic()+.5
            with ThreadPoolExecutor(max_workers=9) as clients:
                observer=clients.submit(watch_backends,lab,env,stop)
                try:
                    calls={}
                    for i, lane in enumerate(LANES):
                        site=((i+rep)%2 if distribution=='balanced' else rep%2)
                        routed[lane]=site
                        calls[lane]=clients.submit(timed_lane, lane,started,args.seconds,rate,ports[site],keys[lane],
                                                  False,expected,targets,f'placement-{rep}-{rate}')
                    results={lane:f.result() for lane,f in calls.items()}
                    elapsed=time.monotonic()-started
                finally:
                    stop.set()
                counts=observer.result()
            ensure(len(counts)>0 and 0<max(c[0] for c in counts)<=budget,'Server connection budget exceeded')
        actual=sql('sample',"""SELECT a.id,count(*) FROM alerts a CROSS JOIN LATERAL unnest(a.history) h
                              WHERE a.customer='ops' AND a.status='ack' AND h.status='ack' AND h.text='slo-fixture'
                              GROUP BY a.id ORDER BY a.id""").splitlines()
        ack=results['ack_readback'][1]
        ensure(ack and sorted(i+'|1' for i in ack)==actual,'Failed ACK reconciliation')
        expected_rows=[]
        for lane,(_,_,ids,parent) in results.items():
            if lane.startswith('sender'):
                ensure(ids and len(set(ids))==len(ids),'Duplicate receipts repeated or missing')
                expected_rows.append('|'.join(('shift-load-'+lane,parent,str(len(ids)),ids[-1])))
        actual=sql('sample',"SELECT resource,id,duplicate_count,last_receive_id FROM alerts WHERE customer='sender' ORDER BY resource").splitlines()
        ensure(sorted(expected_rows)==actual,'Stored sender parents differ')
        return {'arm':arm,'budget':budget,'distribution':distribution,'rate':rate,'repetition':rep+1,
                'placement':routed,'seconds_observed':round(elapsed,3),'server_connection_samples':counts,
                'foreign_controls':2,'ack_histories':len(ack),'reconciled_sender_parents':len(actual),
                'lanes':{k:x[0] for k,x in results.items()}}
    finally:
        cmd('dropdb','sample')


def run(args,lab,env,unused,cmd,sql,base,source):
    keys,expected,targets=seed(lab,env,cmd,sql,args.rig)
    rates=[16] if args.smoke else [48,96]
    specs=list(itertools.product(('fastpath_native','fastpath_pgb'),(4,8),('balanced','one_hot'),rates))
    results=[]
    for rep in range(1 if args.smoke else 2):
        for spec in (specs if rep==0 else reversed(specs)):
            results.append(measure(args,lab,env,cmd,sql,keys,expected,targets,spec,rep))
            print(f'Qualified {spec} repetition {rep+1}',file=sys.stderr,flush=True)
    wheel,=(args.rig/'fastpath'/'wheels').glob('*.whl')
    return {'driver':source,'application':FASTPATH,'wheel_sha256':sha256(wheel.read_bytes()).hexdigest(),
            'postgres':cmd('postgres','--version'),'rows':args.rows,'phase_seconds':args.seconds,
            'application_processes':2,'threads_per_process':8,'total_http_clients':8,'runs':results}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',action='store_true',required=True)
    p.add_argument('--rig',type=Path,required=True)
    p.add_argument('--smoke',action='store_true')
    args=p.parse_args()
    args.rows,args.seconds=(1000,3) if args.smoke else (100000,24)
    with tempfile.TemporaryDirectory(prefix='fp-placement-') as lab:
        print(json.dumps(matrix(Path(lab),args,experiment=lambda *v:run(args,*v),baseline=STOCK),separators=(',',':')))
