"""A scheduled operator shift with exact legacy counts, shared CPU and eight PostgreSQL slots."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
from itertools import product
import json
import os
from pathlib import Path
import sys
import tempfile
from threading import Event
import time

import psycopg2

sys.path.insert(0,str(Path(__file__).resolve().parent))
from run import FASTPATH, LANES, STOCK, db_url, ensure, matrix, request, seed, timed_lane, worker
from duplicates import cpu_limits, worker_resources


def concurrent_sessions(lab,env,stop):
    data=[]
    with closing(psycopg2.connect(db_url('postgres',lab),user=env['PGUSER'],password=env['PGPASSWORD'])) as conn:
        conn.autocommit=True
        with conn.cursor() as cur:
            while not stop.is_set():
                cur.execute("""SELECT COUNT(*) FILTER (WHERE backend_type='client backend'),
                              COUNT(*) FILTER (WHERE backend_type='client backend' AND state='active'),
                              COUNT(*) FILTER (WHERE backend_type='parallel worker' AND state='active')
                        FROM pg_stat_activity WHERE datname='sample'""")
                data.append(cur.fetchone())
                stop.wait(.15)
    return data


def measure(args,lab,env,cmd,sql,keys,expected,targets,rep,treatment):
    paired,indexed,parallel,rate=treatment
    cmd('createdb','-T','seed','sample')
    try:
        sql('sample',f'ALTER DATABASE sample SET max_parallel_workers_per_gather = {parallel}')
        sql('sample','CREATE INDEX alerts_id_pattern ON alerts(id text_pattern_ops)')
        if indexed:
            sql('sample','CREATE INDEX count_cover ON alerts(customer,status,severity) INCLUDE(last_receive_time);'
                         'CREATE INDEX list_order ON alerts(last_receive_time DESC,id)')
        sql('sample','VACUUM ANALYZE alerts; CHECKPOINT')
        worker_env=dict(env,PAIR_COUNTS='on' if paired else 'off')
        with worker('fastpath_native',lab,worker_env,args.rig,keys['east_queue'],cmd,
                    processes=2,threads=4,observe=True) as (port,pids):
            ensure(request(port, keys['west_queue'],'GET','/alert/'+expected['east'][0])[0]==404,'Wrong tenant visibility')
            sql('sample','SELECT pg_stat_statements_reset()')
            before=worker_resources(pids)
            stop=Event()
            start=time.monotonic()+.6
            with ThreadPoolExecutor(max_workers=9) as clients:
                observe=clients.submit(concurrent_sessions,lab,env,stop)
                try:
                    calls={lane:clients.submit(timed_lane,lane,start,args.seconds,rate,port,keys[lane],False,
                                                expected,targets,f'{rep}-{rate}') for lane in LANES}
                    results={k:v.result() for k,v in calls.items()}
                    span=time.monotonic()-start
                finally:
                    stop.set()
                pg_samples=observe.result()
            after=worker_resources(pids)
        ensure(pg_samples and 0<max(r[0] for r in pg_samples)<=8,'Backend budget exceeded')
        stored=sql('sample',"""SELECT resource,id,duplicate_count,last_receive_id FROM alerts WHERE customer='sender'
                              ORDER BY resource""").splitlines()
        sent=[]
        for lane,(_,_,ids,parent) in results.items():
            if lane.startswith('sender'):
                ensure(ids and len(ids)==len(set(ids)),'Duplicate receipt identity changed')
                sent.append('|'.join(('shift-load-'+lane,parent,str(len(ids)),ids[-1])))
        ensure(sorted(sent)==stored,'Persisted duplicate streams differ')
        actual=sql('sample',"""SELECT a.id,count(*) FROM alerts a CROSS JOIN LATERAL unnest(a.history) h
                              WHERE a.customer='ops' AND a.status='ack' AND h.status='ack' AND h.text='slo-fixture'
                              GROUP BY a.id ORDER BY a.id""").splitlines()
        ack=results['ack_readback'][1]
        ensure(ack and sorted(i+'|1' for i in ack)==actual,'ACK history reconciliation failed')
        sql_stats=json.loads(sql('sample',"""SELECT coalesce(json_agg(x),'[]') FROM (
                    SELECT calls, total_exec_time AS ms, shared_blks_hit+shared_blks_read AS blocks,
                           (position('SUM(n)' IN query)>0) AS inner_pairs
                    FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
                    AND query ~* '^SELECT severity, status, GROUPING' ) x"""))
        ensure(sql_stats and all(x['inner_pairs']==paired for x in sql_stats),'Unexpected live count statement')
        return dict(paired=paired,both_indexes=indexed,parallel_workers_allowed=parallel,rate=rate,
                    rep=rep+1,elapsed_s=round(span,3),pg_sessions=pg_samples,pg_counts=sql_stats,
                    worker_cpu_seconds=[(after[p][0]-before[p][0])/os.sysconf('SC_CLK_TCK') for p in pids],
                    worker_pss_kib=[after[p][1] for p in pids],verified_ack=len(ack),verified_sender_parents=len(sent),
                    lanes={lane:r[0] for lane,r in results.items()})
    finally:
        cmd('dropdb','sample')


def run(args,lab,env,unused,cmd,sql,stock,source):
    keys,expected,targets=seed(lab,env,cmd,sql,args.rig)
    with (lab/'conf.py').open('a') as conf:
        conf.write("\nFASTPATH_PAIRED_COUNTS = os.environ.get('PAIR_COUNTS') == 'on'\n")
    sql('seed',"ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed','CREATE EXTENSION pg_stat_statements')
    treatments=list(product((False,True),(False,True),(0,2),(32,) if args.smoke else (96,160)))
    os.environ['CHECK_LEGACY_TOTALS']=str(args.rows)
    results=[]
    for rep in range(1 if args.smoke else 2):
        for t in (treatments if rep==0 else reversed(treatments)):
            results.append(measure(args,lab,env,cmd,sql,keys,expected,targets,rep,t))
            print(f'Verified workload {t}, pass {rep+1}',file=sys.stderr,flush=True)
    whl,=(args.rig/'fastpath/wheels').glob('*.whl')
    return {'driver':source,'application':FASTPATH,'wheel_sha256':sha256(whl.read_bytes()).hexdigest(),
            'rows':args.rows,'phase_seconds':args.seconds,'postgres':cmd('postgres','--version'),
            'system':cpu_limits(),'processes':2,'threads_each':4,'native_slots_each':4,'runs':results}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',action='store_true',required=True)
    p.add_argument('--rig',type=Path,required=True)
    p.add_argument('--smoke',action='store_true')
    args=p.parse_args()
    args.rows,args.seconds=(1000,3) if args.smoke else (100000,24)
    with tempfile.TemporaryDirectory(prefix='fp-count-load-') as lab:
        print(json.dumps(matrix(Path(lab),args,experiment=lambda *a:run(args,*a),baseline=STOCK),separators=(',',':')))
