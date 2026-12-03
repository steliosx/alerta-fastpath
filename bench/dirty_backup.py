"""Compare real fast/spread PostgreSQL backups on a measured dirty alert working set."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import perf_counter, sleep

from backup_limit_probe import probe
import online_backup_restore as trial
from indexed_history_product import http, prepare
import mixed_history_senders as mixed
import sustained_render as load


ROWS_TO_DIRTY = 8000
DURATION = 75
MODES = ('control', 'fast', 'spread')
SETTINGS = '-c shared_buffers=256MB -c checkpoint_timeout=150 -c checkpoint_completion_target=0.20 -c max_wal_size=2GB'


def dirty_buffers(cur):
    cur.execute("""SELECT count(*) FILTER (WHERE isdirty),
           count(*) FILTER (WHERE isdirty AND reldatabase=d.oid),
           count(*) FILTER (WHERE isdirty AND reldatabase=d.oid AND relfilenode=pg_relation_filenode('alerts')),
           count(*) FILTER (WHERE isdirty AND reldatabase=d.oid AND relfilenode=pg_relation_filenode('alerts_pkey'))
           FROM pg_buffercache CROSS JOIN pg_database d WHERE d.datname=current_database()""")
    return dict(zip(('cluster','database','alert_heap','alert_pk'),cur.fetchone()))


def mark_dirty(cur):
    # An actual counter change on deterministic rows from the alert heap. IDs
    # are UUIDs distributed through the physical seed, so this touches many pages.
    cur.execute("""CREATE TEMP TABLE touched_ids AS SELECT id FROM alerts
                   WHERE resource LIKE %s ORDER BY id LIMIT %s""",('node-%', ROWS_TO_DIRTY))
    cur.execute('SELECT md5(string_agg(id,\',\' ORDER BY id)) FROM touched_ids')
    fingerprint=cur.fetchone()[0]
    cur.execute('CHECKPOINT')
    before=dirty_buffers(cur)
    checkpoint=mixed.scalar(cur,'SELECT checkpoint_lsn FROM pg_control_checkpoint()')
    cur.execute('UPDATE alerts a SET duplicate_count=a.duplicate_count+1 FROM touched_ids t WHERE a.id=t.id')
    trial.require(cur.rowcount==ROWS_TO_DIRTY,'Wrong number of pre-dirtied alerts')
    after=dirty_buffers(cur)
    print('Prepared dirty baseline:', before, after, file=sys.stderr, flush=True)
    trial.require(after['alert_heap']>=2500 and after['database']>=4096,'Too few physically dirty alert pages')
    return {'rows':ROWS_TO_DIRTY,'id_set_md5':fingerprint,'before':before,'after':after,'prior_checkpoint':checkpoint}


def backup_or_control(lab,env,start,mode):
    sleep(max(0,start+trial.BACKUP_START-perf_counter()))
    with closing(mixed.connect(lab,'active')) as conn, conn.cursor() as cur:
        delivery=dirty_buffers(cur)
        stats=trial.count_snapshot(cur)
        prior=mixed.scalar(cur,'SELECT checkpoint_lsn FROM pg_control_checkpoint()')
        point=round(1000*(perf_counter()-start),3)
        trial.require(delivery['alert_heap']>=2500 and delivery['database']>=4096, 'Working set drained before backup')
    binfo=trial.backup(lab,env,start,mode) if mode!='control' else None
    return delivery,stats,prior,point,binfo


def observe(lab,start):
    data=[]
    with closing(mixed.connect(lab,'active')) as conn,conn.cursor() as cur:
        for tick in range(0,DURATION+1,2):
            sleep(max(0,start+tick-perf_counter()))
            buf=dirty_buffers(cur)
            cur.execute('SELECT phase FROM pg_stat_progress_basebackup')
            progress=[r[0] for r in cur.fetchall()]
            snapshot=trial.count_snapshot(cur)
            data.append({'time_ms':round((perf_counter()-start)*1000,3),'dirty':buf,'basebackup':progress,
                         'checkpointer':snapshot['checkpointer']})
    return data


def timed(lab,env,cur,keys,controls,port,mode):
    baseline=mixed.senders_state(cur)
    warm={}
    for name in mixed.ROLES:
        load.history_request(port,keys[name],controls[name])
    for name in mixed.ROUTES:
        alert,_,_=mixed.sender_request(port,keys['east'],name,1)
        warm[name]=alert['lastReceiveId']
    prepared=mark_dirty(cur)
    begin_counts=trial.count_snapshot(cur)
    start=perf_counter()+.2
    with ThreadPoolExecutor(6) as jobs:
        action=jobs.submit(backup_or_control,lab,env,start,mode)
        watcher=jobs.submit(observe,lab,start)
        lanes={name:jobs.submit(load.sample_lane,name,start,port,keys,controls,baseline,warm.get(name),DURATION)
               for name in load.RATES}
        observations={name:job.result() for name,job in lanes.items()}
        launch,launch_stats,prior,launch_ms,binfo=action.result()
        profile=watcher.result()
        sleep(max(0,start+DURATION-perf_counter()))
    end_counts=trial.count_snapshot(cur)
    wal=mixed.scalar(cur,'SELECT pg_wal_lsn_diff(%s,%s)::bigint',(end_counts['lsn'],begin_counts['lsn']))
    counts={}
    seen=set()
    stored=mixed.senders_state(cur)
    for route in mixed.ROUTES:
        data,receipts,last=observations[route]
        count=len(data['requests'])+1
        trial.require(not receipts.intersection(seen) and len(receipts)==count, 'Nonunique sender receipt')
        seen.update(receipts)
        trial.require(stored[route]==[baseline[route][0],count,last,100,baseline[route][4]],'Unconfirmed receiver state')
        counts[route]=count
    for name,(data,_,_) in observations.items():
        trial.require(not data['errors'] and data['offered']==len(data['requests'])+data['missed'],'Unexpected HTTP fault')
    trial.require(prior==prepared['prior_checkpoint'],'A checkpoint intervened between controlled dirtying and launch')
    if binfo:
        trial.require(0<=binfo['begin_ms']-launch_ms<250 and 10000<binfo['duration_ms'] and binfo['end_ms']<DURATION*1000,
                      'Backup launch, overlap or duration differed from the bounded plan')
        pages=end_counts['checkpointer']['buffers_written']-begin_counts['checkpointer']['buffers_written']
        trial.require(pages>=4096, f'Backup checkpoint wrote too few buffers ({pages})')
    return {'original':baseline,'prepared':prepared,'dirty_at_launch':launch,'snapshot_at_launch':launch_stats,
            'management_launch_ms':launch_ms,'observed_progress':profile,'backup':binfo,
            'confirmed_counts_including_warm':counts,'lanes':{n:d for n,(d,_,_) in observations.items()},
            'metrics_before':begin_counts,'metrics_after':end_counts,'wal_lsn_bytes':wal}


def run(base,smoke):
    limits=probe()
    os.environ['FASTPATH_PG_BINDIR']=str(trial.PG)
    build=base/'build'
    build.mkdir()
    digest,queries,_=prepare(build,trial.PRODUCT,False)
    migration=(build/'projected/alerta/sql/indexed_history.sql').read_text()
    phases=[]
    orders=(('spread',),) if smoke else (MODES,tuple(reversed(MODES)))
    for cycle,order in enumerate(orders,1):
        for mode in order:
            print(f'Start {cycle} {mode}',file=sys.stderr,flush=True)
            with TemporaryDirectory(prefix='fp-dirty-') as private:
                record=trial.one(Path(private),build,queries,migration,mode,measurement=timed,
                                 additional_settings=SETTINGS,setup_sql='CREATE EXTENSION pg_buffercache')
            phases.append(dict(cycle=cycle,**record))
            print(f"Qualified {cycle} {mode} dirty={record['dirty_at_launch']}",file=sys.stderr,flush=True)
    counts=[r['dirty_at_launch']['database'] for r in phases]
    heaps=[r['dirty_at_launch']['alert_heap'] for r in phases]
    trial.require(max(counts)/min(counts)<=1.04 and max(heaps)/min(heaps)<=1.04
                  and len({p['prepared']['id_set_md5'] for p in phases})==1, 'Unequal dirty working sets')
    return {'application':trial.PRODUCT,'harness':http.resolve_commit('HEAD'),'wheel_sha256':digest,'linux_limits':limits,
            'rows':load.ROWS,'duration_seconds':DURATION,'rates':load.RATES,'backup_KiBps':trial.CAP,
            'server_options':SETTINGS,'smoke':smoke,'phases':phases}


if __name__=='__main__':
    import argparse
    args=argparse.ArgumentParser(description=__doc__)
    args.add_argument('--disposable-local',required=True,action='store_true')
    args.add_argument('--smoke',action='store_true')
    choice=args.parse_args()
    with TemporaryDirectory(prefix='fp-dirty-build-') as directory:
        print(json.dumps(run(Path(directory),choice.smoke),separators=(',',':')))
