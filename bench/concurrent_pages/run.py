"""Stagger eight authenticated operator tabs over the established million-alert, three-tenant fixture."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
import gzip
from hashlib import sha256
from http.client import HTTPConnection
from itertools import product
import json
import os
from pathlib import Path
import shutil
import socket
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep
from urllib.parse import urlencode

import psycopg2

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
import count_page_snapshot as scale
import multi_customer_queue as joint
from pool_matrix import daemon, db_url, matrix, wait_ready

WHEEL='3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef'
CUTS={'full':joint.CUTOFF, 'earlier':(datetime(2020,1,1,tzinfo=timezone.utc)+timedelta(seconds=999950)).strftime('%Y-%m-%dT%H:%M:%S.%fZ')}
ROLES=('large','quiet')
OFFSETS=(0,.004,.011,.019,.032,.043,.057,.073)
WAVES=12


def must(value, detail):
    if not value:
        raise ValueError(str(detail))


def oracle(cur, source):
    old=json.loads(gzip.decompress((source/'bench/results/2026-12-03-page-scale-pg18-1000000.json.gz').read_bytes()))
    expected={}
    for role,cut in product(ROLES,CUTS):
        binds=(role,CUTS[cut])
        cur.execute("""SELECT severity,status,count(*) FROM alerts WHERE customer=%s AND last_receive_time<=%s::timestamp
                    GROUP BY 1,2""",binds)
        severities,states=Counter(),Counter()
        for severity,status,n in cur.fetchall():
            severities[severity]+=n
            states[status]+=n
        cur.execute("""SELECT id,resource,severity,status FROM alerts WHERE customer=%s AND last_receive_time<=%s::timestamp
                   ORDER BY last_receive_time DESC LIMIT 10""",binds)
        rows=cur.fetchall()
        expected[role,cut]=dict(rows=rows,status=dict(states),severity=dict(severities),total=sum(states.values()),
                                digest=old['http_digests'][role+'/10'] if cut=='full' else None)
    must(expected['large','full']['total']==600000 and expected['quiet','full']['total']==10000, 'million population')
    must(all(expected[role,'earlier']['total']<expected[role,'full']['total'] for role in ROLES),'earlier cutoff')
    return expected


def http(port,token,role,cut,target):
    now=monotonic()
    params={'page-size':10,'sort-by':'lastReceiveTime','to-date':CUTS[cut]}
    try:
        with closing(HTTPConnection('127.0.0.1',port,timeout=9)) as client:
            client.request('GET','/alerts?'+urlencode(params),headers={'Authorization':'Bearer '+token,'Accept-Encoding':'identity'})
            response=client.getresponse()
            raw=response.read(1048577)
            code=response.status
    except (TimeoutError,OSError) as exc:
        return dict(status=type(exc).__name__,ms=round((monotonic()-now)*1000,3))
    ms=round((monotonic()-now)*1000,3)
    must(len(raw)<=1048576,'response size')
    doc=json.loads(raw)
    if code in (500,503):
        msg=str(doc.get('message','')).lower()
        return dict(status='sql_timeout' if 'statement timeout' in msg else 'http_'+str(code),ms=ms)
    must(code==200 and doc['status']=='ok', ('unexpected HTTP',code,role,cut))
    ids=[(r['id'],r['resource'],r['severity'],r['status']) for r in doc['alerts']]
    correct=(ids==target['rows'] and doc['total']==target['total'] and doc['severityCounts']==target['severity'] and
             doc['statusCounts']==target['status'] and all(r['customer']==role for r in doc['alerts']) and
             doc['page']==1 and doc['pageSize']==10 and doc['more'] and doc['lastTime'])
    must(correct, ('wrong ordered body or scoped counts',role,cut))
    hashed=sha256(json.dumps(doc,sort_keys=True).encode()).hexdigest()
    if target['digest']:
        must(target['digest']==hashed,('complete response mismatch',role,cut,target['digest'],hashed))
    return dict(status='ok',ms=ms,digest=hashed,bytes=len(raw))


@contextmanager
def server(lab,env,uri,manifest,combined,paired,parallel):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0)); sock.listen(64); port=sock.getsockname()[1]
        args=[Path(sys.executable).parent/'gunicorn','--workers','2','--threads','4','--bind',
              f'fd://{sock.fileno()}','worker:create_app()']
        config=dict(env,DATABASE_URL=uri, COMBINED=str(int(combined)),PAIRED=str(int(paired)),LAB_MANIFEST=str(manifest),
                    GUNICORN_CMD_ARGS='--no-control-socket')
        with daemon(args,config,lab,lab/'workers.log',(sock.fileno(),)) as proc:
            wait_ready(proc,lambda:len(list(manifest.iterdir()))==2)
            loaded=[json.loads(file.read_text()) for file in manifest.iterdir()]
            must(all(x==dict(wheel=WHEEL,combined=combined,paired=paired,parallel=parallel,statement_timeout='7s') for x in loaded),
                 ('loaded wheel/settings',loaded))
            yield port


def sqlstats(cur):
    cur.execute("""SELECT query,calls,total_exec_time,shared_blks_hit+shared_blks_read,temp_blks_written,
           to_jsonb(s)->>'parallel_workers_to_launch',to_jsonb(s)->>'parallel_workers_launched'
          FROM pg_stat_statements s WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())""")
    stats={}
    for query,calls,ms,buffers,temp,planned,launched in cur.fetchall():
        text=' '.join(query.split())
        if text.startswith('WITH first_page_counts AS'):
            kind='combined'
        elif text.startswith('SELECT severity, status, GROUPING'):
            kind='counts'
        elif text.startswith('SELECT id, resource, event, environment') and 'ORDER BY' in text:
            kind='page'
        else:
            continue
        stats[kind]=dict(calls=calls,exec_ms=round(ms,2),buffers=buffers,temp_written=temp,paired='SUM(n)' in text,
                         workers_planned=None if planned is None else int(planned),workers_launched=None if launched is None else int(launched))
    return stats


def observe(uri,env,stop,readings,errors):
    try:
        with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn, conn.cursor() as cur:
            conn.autocommit=True
            while not stop.is_set():
                cur.execute("""SELECT count(*) FILTER (WHERE backend_type='parallel worker'),
                              count(*) FILTER (WHERE backend_type='client backend') FROM pg_stat_activity
                              WHERE datname=current_database() AND pid<>pg_backend_pid() AND state='active'
                                AND backend_type IN ('parallel worker','client backend')""")
                readings.append(cur.fetchone())
                stop.wait(.04)
    except Exception as exc:
        errors.append(type(exc).__name__)


def burst(port,tokens,baseline,role_order,uri,env,cur,period,flags):
    stop=Event()
    observations,errors=[],[]
    sampler=Thread(target=observe,args=(uri,env,stop,observations,errors))
    pending={}
    sent=[]
    cur.execute('SELECT pg_stat_statements_reset()')
    start=monotonic()+.05
    sampler.start()
    try:
        with ThreadPoolExecutor(8) as clients:
            for wave in range(WAVES):
                for tab,offset in enumerate(OFFSETS):
                    scheduled=start+wave*period+offset
                    sleep(max(0,scheduled-monotonic()))
                    role=role_order[tab]
                    cut='earlier' if (wave+tab)%4==0 else 'full'
                    row=dict(tab=tab,role=role,cut=cut,wave=wave,offer_ms=round((scheduled-start)*1000,1))
                    old=pending.get(tab)
                    if old is not None and not old.done():
                        sent.append((row,None))
                        continue
                    def request(one=row,ident=tab):
                        began=monotonic()
                        item=http(port,tokens[ident],one['role'],one['cut'],baseline[one['role'],one['cut']])
                        item.update(begin_ms=round((began-start)*1000,3),finish_ms=round((monotonic()-start)*1000,3))
                        return item
                    pending[tab]=clients.submit(request)
                    sent.append((row,pending[tab]))
            results=[dict(meta,**(job.result() if job else {'status':'skipped_busy_tab'})) for meta,job in sent]
    finally:
        stop.set();sampler.join()
    duration=max(WAVES*period,max((r.get('finish_ms',0)/1000 for r in results),default=0))
    stats=sqlstats(cur)
    outcomes=Counter(row['status'] for row in results)
    must(not errors and observations and sum(outcomes.values())==WAVES*8,'request reconciliation')
    must(outcomes['ok']>0,'no successful desk responses')
    if sum(n for k,n in outcomes.items() if k not in ('ok','skipped_busy_tab'))==0:
        wanted={'combined':outcomes['ok']} if flags[0] else {'counts':outcomes['ok'],'page':outcomes['ok']}
        must({k:v['calls'] for k,v in stats.items()}==wanted,('SQL counts',stats,wanted))
    must(all(s['paired']==flags[1] for k,s in stats.items() if k in ('counts','combined')),'paired plan')
    return dict(period_s=period,duration_s=round(duration,4),samples=results,outcomes=outcomes,statements=stats,
                snapshots=len(observations),max_simultaneous_workers=max(s[0] for s in observations),
                max_active_sessions=max(s[1] for s in observations),worker_samples=sum(s[0] for s in observations),
                samples_with_workers=sum(s[0]>0 for s in observations))


def run(args,lab,env,admin,cmd,sql,base,driver):
    shutil.copy(HERE/'worker.py',lab/'worker.py')
    sql('seed',"ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed',"""CREATE EXTENSION pg_stat_statements;
          CREATE INDEX count_cover ON alerts(customer,status,severity) INCLUDE(last_receive_time);
          CREATE INDEX list_order ON alerts(last_receive_time DESC,id);
          VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as conf:
        conf.write(f"\nCUSTOMER_VIEWS=True\nBASE_URL='https://desk.invalid'\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\n"
                   "FASTPATH_POOL_SIZE=4\nFASTPATH_CONSISTENT_FIRST_PAGE=os.environ.get('COMBINED')=='1'\n"
                   "FASTPATH_PAIRED_COUNTS=os.environ.get('PAIRED')=='1'\n")
    uri=db_url('seed',lab)
    names=[f'concurrent-tab-{i}' for i in range(8)]
    roles=['large','quiet']*4
    joint.SCOPES.update({name:[roles[n]] for n,name in enumerate(names)})
    tokens=[joint.token(env,name) for name in names]
    samples=[]
    with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as control,control.cursor() as cur:
        control.autocommit=True
        seed=scale.verify_seed(cur,args.rows)
        expected=oracle(cur,args.source)
        cur.execute("""SELECT pg_database_size(current_database()),pg_total_relation_size('alerts'),
                   current_setting('shared_buffers'),current_setting('work_mem'),current_setting('max_parallel_workers'),
                   current_setting('max_worker_processes')""")
        physical=cur.fetchone()
        # Interleave flag/cap combinations within each visit; visit two reverses the complete order and arrival rates.
        cells=[(False,False,0),(True,True,2),(True,False,2),(False,True,0),
               (False,True,2),(True,False,0),(True,True,0),(False,False,2)]
        for visit in range(2):
            reverse=(args.order=='reverse')!=(visit==1)
            for combined,paired,parallel in (reversed(cells) if reverse else cells):
                sql('seed',f"ALTER DATABASE seed SET max_parallel_workers_per_gather={parallel}; ALTER DATABASE seed SET statement_timeout='7s';")
                identity=lab/f'cell-{len(samples)}'
                identity.mkdir()
                with server(lab,env,uri,identity,combined,paired,parallel) as port:
                    serial={}
                    serial_statements={}
                    for role,cut in product(ROLES,CUTS):
                        idx=roles.index(role)
                        t=expected[role,cut]
                        first=http(port,tokens[idx],role,cut,t)
                        must(first['status']=='ok','warm request')
                        if t['digest'] is None:
                            t['digest']=first['digest']
                        timings=[]
                        cur.execute('SELECT pg_stat_statements_reset()')
                        for n in range(4):
                            reading=http(port,tokens[idx],role,cut,t)
                            must(reading['status']=='ok','serial baseline')
                            timings.append(reading['ms'])
                        key=f'{role}/{cut}'
                        serial[key]=timings
                        serial_statements[key]=sqlstats(cur)
                        want={'combined':4} if combined else {'counts':4,'page':4}
                        must({k:v['calls'] for k,v in serial_statements[key].items()}==want,('serial SQL counts',key))
                    rates=(.25,1.) if reverse else (1.,.25)
                    loads=[burst(port,tokens,expected,roles,uri,env,cur,period,(combined,paired)) for period in rates]
                    if parallel==0:
                        must(all(m['max_simultaneous_workers']==0 for m in loads),'workers present with zero cap')
                samples.append(dict(visit=visit+1,sequence=len(samples),combined=combined,paired=paired,
                                    parallel=parallel,serial_ms=serial,serial_statements=serial_statements,loads=loads))
                backup=args.source.parent/'completed-cells.json'
                backup.write_text(json.dumps({'qualified_cells':samples,'harness':driver,'wheel':WHEEL},separators=(',',':')))
                print('Qualified',visit+1,combined,paired,parallel,
                      [(s['outcomes'],s['max_simultaneous_workers']) for s in loads],file=sys.stderr,flush=True)
    return dict(product='bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c',wheel_sha256=WHEEL,harness=driver,fixture='a0be0ffa4f7372f307619789d9c9368a830cfe72',
                seed=seed,rows=args.rows,cpus=len(os.sched_getaffinity(0)),postgres=cmd('postgres','--version'),
                physical=dict(zip(('db_bytes','alerts_bytes','shared_buffers','work_mem','max_parallel_workers','max_worker_processes'),physical)),
                simultaneous_tabs=8,workers=2,threads_per_worker=4,pool_slots_per_worker=4,waves=WAVES,
                case_oracles={role+'/'+cut:{k:v for k,v in t.items() if k!='rows'} for (role,cut),t in expected.items()},
                results=samples)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.add_argument('--source',type=Path,required=True)
    parser.add_argument('--order',choices=('forward','reverse'),default='forward')
    args=parser.parse_args()
    args.rows=1000000
    with TemporaryDirectory(prefix='fp-million-') as directory:
        result=matrix(Path(directory),args,experiment=lambda *call:run(args,*call),fixture=scale.page_fixture,fixture_timeout=300)
        print(json.dumps(result,separators=(',',':')))
