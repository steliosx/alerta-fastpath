"""Measure online physical backup load and verify a receipt-scoped recovery point on a separate postmaster."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter, sleep, time
from uuid import uuid4

import mixed_history_senders as mixed
import postgres_versions as engine
import sustained_render as load
from indexed_history_product import http, prepare


PRODUCT = 'a6de776d6173f978aba4dbc19b61c40fce87549d'
MODES = ('mixed_control', 'mixed_backup', 'quiet_backup')
CAP = 12288  # KiB/s; data copy only, streaming WAL is captured separately.
BACKUP_START = 5.0
PG = Path('/usr/lib/postgresql/18/bin')


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def command(name, env, *args, timeout=90):
    call = subprocess.run([str(PG/name), *map(str,args)], env=env, capture_output=True, text=True, timeout=timeout)
    if call.returncode:
        raise ValueError(f'{name} exited {call.returncode}: {call.stderr[-900:]}')
    return call.stdout.strip()


def count_snapshot(cur):
    cur.execute('SELECT pg_stat_clear_snapshot()')
    cur.execute('SELECT num_timed,num_requested,write_time,sync_time,buffers_written FROM pg_stat_checkpointer')
    names = ('timed','requested','write_ms','sync_ms','buffers_written')
    check = dict(zip(names,cur.fetchone()))
    cur.execute('SELECT wal_records,wal_fpi,wal_bytes::bigint,pg_current_wal_insert_lsn() FROM pg_stat_wal')
    records, fpi, counted_bytes, lsn = cur.fetchone()
    return {'checkpointer':check,'wal_records':records,'wal_full_page_images':fpi,'wal_record_bytes':counted_bytes,'lsn':lsn}


def backup(lab, env, start, checkpoint='fast'):
    sleep(max(0, start+BACKUP_START-perf_counter()))
    destination = lab/'base'
    begin = perf_counter()
    command('pg_basebackup', env, '--pgdata',destination,'--format=plain','--wal-method=stream','--checkpoint='+checkpoint,
            '--max-rate',str(CAP),'--manifest-checksums=SHA256','--no-password',timeout=80)
    end=perf_counter()
    m=json.loads((destination/'backup_manifest').read_bytes())
    files=m['Files']
    require(all(entry.get('Checksum-Algorithm')=='SHA256' for entry in files if entry['Size']), 'Missing base file checksum')
    return {'begin_ms':round(1000*(begin-start),3),'end_ms':round(1000*(end-start),3),
            'duration_ms':round(1000*(end-begin),3),'file_count':len(files),'manifest_file_bytes':sum(f['Size'] for f in files),
            'manifest_sha256':sha256((destination/'backup_manifest').read_bytes()).hexdigest(),
            'base_wal_ranges':m['WAL-Ranges']}


def timed(lab, env, cur, keys, controls, port, mode):
    original=mixed.senders_state(cur)
    last = {}
    for role in mixed.ROLES:
        load.history_request(port,keys[role],controls[role])
    for route in mixed.ROUTES:
        a,_,_=mixed.sender_request(port,keys['east'],route,1)
        last[route]=a['lastReceiveId']
    # Place a repeatable prior checkpoint and a few real used-key/metric pages before the timed region.
    cur.execute('CHECKPOINT')
    for role in mixed.ROLES:
        load.history_request(port,keys[role],controls[role])
    begin_counts=count_snapshot(cur)
    start=perf_counter()+.20
    with ThreadPoolExecutor(5) as clients:
        b=clients.submit(backup,lab,env,start) if mode!='mixed_control' else None
        jobs={n:clients.submit(load.sample_lane,n,start,port,keys,controls,original,last.get(n))
              for n in load.RATES} if mode!='quiet_backup' else {}
        observations={n:j.result() for n,j in jobs.items()}
        binfo=b.result() if b else None
        sleep(max(0,start+load.DURATION-perf_counter()))
    end_counts=count_snapshot(cur)
    # Checkpointer stats can lag until a reporting boundary. The WAL positions are synchronous.
    wal=mixed.scalar(cur,'SELECT pg_wal_lsn_diff(%s,%s)::bigint',(end_counts['lsn'],begin_counts['lsn']))
    all_receipts=set()
    durable=mixed.senders_state(cur)
    accepted={}
    for route in mixed.ROUTES:
        if route in observations:
            lane, ids, receipt=observations[route]
            require(not lane['errors'] and not all_receipts.intersection(ids), 'Timed route error or duplicate receipt')
            require(len(ids)==1+len(lane['requests']), 'Duplicate accepted sender receipt')
            all_receipts.update(ids)
            count=1+len(lane['requests'])
        else:
            receipt,count=last[route],1
        require(durable[route]==[original[route][0],count,receipt,100,original[route][4]], 'Durable sender mismatch')
        accepted[route]=count
    if binfo and mode=='mixed_backup':
        for n,(data,_,_) in observations.items():
            require(sum(binfo['begin_ms']<=r[1]<binfo['end_ms'] for r in data['requests'])>=10,
                    'Insufficient measured overlap for '+n)
        require(binfo['end_ms']<load.DURATION*1000,'Backup escaped the identical offered traffic window')
    for name,(data,_,_) in observations.items():
        require(not data['errors'] and data['offered']==data['missed']+len(data['requests']),'Invalid desk or sender delivery')
    return {'lanes':{n:d for n,(d,_,_) in observations.items()}, 'backup':binfo, 'original':original,
            'confirmed_counts_including_warm':accepted, 'metrics_before':begin_counts,'metrics_after':end_counts,
            'wal_lsn_bytes':wal}


def ack(port, key, ident, token, text):
    with closing(HTTPConnection('127.0.0.1',port,timeout=12)) as conn:
        conn.request('PUT','/operator/alerts/'+ident+'/ack',json.dumps({'action':'ack','text':text}),
                     {'Authorization':'Key '+key,'Content-Type':'application/json','Idempotency-Key':token})
        reply=conn.getresponse()
        body=json.loads(reply.read())
        require(reply.status==200 and body.get('actionState')=='completed', 'Scoped ACK did not complete')


def current_state(cur, markers):
    out={'senders':mixed.senders_state(cur),'desks':{}}
    for name, ident in markers.items():
        cur.execute("""SELECT status,customer,cardinality(history),(SELECT count(*) FROM unnest(history) h
                     WHERE h.id=a.id AND h.type='ack' AND h.text=%s) FROM alerts a WHERE id=%s""", ('pitr-'+name,ident))
        out['desks'][name]=list(cur.fetchone())
    cur.execute('SELECT outcome,count(*) FROM fastpath_ack_receipts GROUP BY 1')
    out['ack_receipts']=dict(cur.fetchall())
    return out


def add_cutoff(lab, cur, keys, writer, port, timed_info):
    cur.execute("SELECT resource,id FROM alerts WHERE resource IN ('node-1','node-8') ORDER BY resource")
    markers=dict(zip(('keep','exclude'),[row[1] for row in cur.fetchall()]))
    require(len(markers)==2, 'Missing private ACK controls')
    initial=current_state(cur,markers)
    tokens={name:'v2.'+str(int(time()))+'.'+str(uuid4()) for name in markers}
    confirmation={}
    for rank,name in enumerate(('keep','exclude'),1):
        ack(port,writer,markers[name],tokens[name],'pitr-'+name)
        confirmation[name]={}
        for route in mixed.ROUTES:
            expected=timed_info['confirmed_counts_including_warm'][route]+rank
            a,_,_=mixed.sender_request(port,keys['east'],route,expected)
            confirmation[name][route]=a['lastReceiveId']
        if name=='keep':
            before=current_state(cur,markers)
            point=mixed.scalar(cur,"SELECT pg_create_restore_point('fastpath_receipt_cutoff')")
    after=current_state(cur,markers)
    require(before['ack_receipts']=={'completed':1} and after['ack_receipts']=={'completed':2},'Private ACK receipt count mismatch')
    require(initial['desks']['exclude']==before['desks']['exclude'] and before['desks']['keep'][0]=='ack'
            and before['desks']['keep'][3]==1 and after['desks']['exclude'][0]=='ack' and after['desks']['exclude'][3]==1,
            'Checkpoint did not distinguish recorded before/after ACKs')
    for route in mixed.ROUTES:
        require(before['senders'][route][2]==confirmation['keep'][route] and after['senders'][route][2]==confirmation['exclude'][route]
                and before['senders'][route][1]+1==after['senders'][route][1]
                and confirmation['keep'][route]!=confirmation['exclude'][route], 'Invalid sender cutoff')
    return markers, tokens, {'restore_point':'fastpath_receipt_cutoff','restore_point_lsn':point,'operator_target_ids':markers,
                             'operator_token_sha256':{name:sha256(t.encode()).hexdigest() for name,t in tokens.items()},'source_at_fence':before,
                             'source_after_fence':after,'positive_identities':confirmation}


def restore_and_verify(lab,env,keys,writer,build,markers,tokens,fence,control,binfo):
    t=perf_counter()
    command('pg_verifybackup',env,'--exit-on-error',lab/'base')
    verify_ms=round(1000*(perf_counter()-t),3)
    p=fence['restore_point_lsn']
    end=binfo['base_wal_ranges'][-1]['End-LSN']
    require(mixed.scalar(control,'SELECT %s::pg_lsn > %s::pg_lsn',(p,end)), 'Recovery cutoff predates backup end')
    control.execute('SELECT pg_walfile_name(pg_current_wal_insert_lsn()),pg_switch_wal()')
    wal_file=control.fetchone()[0]
    archive=lab/'archive'
    deadline=perf_counter()+20
    while not (archive/wal_file).is_file() and perf_counter()<deadline:
        sleep(.05)
    require((archive/wal_file).is_file(), 'Recovery WAL segment was not archived')
    restore=lab/'restored'
    restore.mkdir()
    engine.setup(restore,build)
    # Copy after verification so the original manifest and unmodified base remain available.
    start=perf_counter()
    shutil.copytree(lab/'base',restore/'pg')
    with (restore/'pg/postgresql.auto.conf').open('a') as f:
        f.write(f"\nrestore_command='cp {archive}/%f %p'\nrecovery_target_name='fastpath_receipt_cutoff'\n"
                "recovery_target_action='promote'\nrecovery_target_timeline='current'\n")
    (restore/'pg/recovery.signal').touch()
    restored_env=dict(env,PGHOST=str(restore),DATABASE_URL=http.db_url('active',restore),ALERTA_SVR_CONF_FILE=str(restore/'conf.py'))
    opts=f"-h '' -p {http.DB_PORT} -k {restore} -c archive_mode=off -c max_connections=16 -c shared_buffers=32MB"
    try:
        command('pg_ctl',restored_env,'-D',restore/'pg','-l',restore/'restore.log','-o',opts,'-w','start',timeout=45)
        deadline=perf_counter()+20
        with closing(mixed.connect(restore,'active')) as mon,mon.cursor() as cur:
            while mixed.scalar(cur,'SELECT pg_is_in_recovery()') and perf_counter()<deadline:
                sleep(.05)
            require(not mixed.scalar(cur,'SELECT pg_is_in_recovery()'), 'Restored server did not promote at target')
            restored=current_state(cur,markers)
            require(restored==fence['source_at_fence'] and restored!=fence['source_after_fence'],'Restored state differs from cutoff')
            cur.execute("SELECT pg_walfile_name(pg_current_wal_insert_lsn())")
            timeline=int(cur.fetchone()[0][:8],16)
            require(timeline > binfo['base_wal_ranges'][-1]['Timeline'], 'Promoted timeline did not advance')
            recovered_ms=round(1000*(perf_counter()-start),3)
            # Use the archived source keys against the restored DB, always on its own socket.
            with load.server(restore,restored_env,'after',keys['admin']) as (port,_):
                for name, ident in markers.items():
                    status,body,_=http.wire_request(port,'/alert/'+ident,keys['acme'])
                    row=json.loads(body).get('alert',{})
                    require(status==200 and row['id']==ident and row['customer']=='acme' and row['status']==restored['desks'][name][0],
                            'Scoped HTTP recovery failed')
                foreign=restored['senders']['generic'][0]
                require(http.wire_request(port,'/alert/'+foreign,keys['acme'])[0]==404,'Restored foreign alert visible')
                for route in mixed.ROUTES:
                    ident=restored['senders'][route][0]
                    status,body,_=http.wire_request(port,'/alert/'+ident,keys['east'])
                    row=json.loads(body).get('alert',{})
                    require(status==200 and row.get('lastReceiveId')==restored['senders'][route][2]
                            and row['duplicateCount']==restored['senders'][route][1], 'Missing restored sender receipt')
                ack(port,writer,markers['keep'],tokens['keep'],'pitr-keep')
            require(current_state(cur,markers)==restored,'Recovered ACK retry created new history or receipt')
        logs=(restore/'restore.log').read_text()
        require('fastpath_receipt_cutoff' in logs and 'recovery stopping at restore point' in logs,
                'PostgreSQL did not report stopping at the named restore point')
    finally:
        if (restore/'pg/postmaster.pid').is_file():
            command('pg_ctl',restored_env,'-D',restore/'pg','-m','fast','-w','stop')
    return {'pg_verifybackup':'passed','verify_ms':verify_ms,'copy_to_db_verified_ms':recovered_ms,
            'source_timeline':binfo['base_wal_ranges'][-1]['Timeline'],'restored_timeline':timeline,
            'server_reported_named_stop':True,'restored_state':restored,'restored_http_verified':True,'foreign_read_http':404,
            'retained_ack_replay_created_no_write_to_target_or_receipt':True}


def one(lab,build,queries,migration,mode, *, measurement=timed, additional_settings='', setup_sql=None):
    engine.setup(lab,build)
    archive=lab/'archive'
    archive.mkdir()
    # Private temp paths have no spaces or configuration quoting characters.
    require(re.fullmatch(r'[/a-zA-Z0-9_-]+',str(archive)), 'Unsupported private temporary folder')
    # Atomic rename prevents a restore process from seeing a partially copied WAL segment.
    arch=f"cp %p {archive}/%f.tmp && mv {archive}/%f.tmp {archive}/%f"
    auto="-c archive_mode=on -c wal_level=replica -c archive_command="+shlex.quote(arch)
    with http.cluster(lab,auto+' '+additional_settings) as (env,sql,version):
        if setup_sql:
            sql(setup_sql)
        require(int(sql('SHOW server_version_num'))==180007, 'Wrong PG minor')
        keys,controls=mixed.seed(lab,env,queries,sql,load.ROWS)
        writer=http.command([str(Path(sys.executable).parent/'alertad'),'key','--force','--username','bench@example.invalid',
            '--scope','read:alerts','--scope','write:alerts','--customer','acme','--duration','10800'],
            dict(env,PYTHONPATH=str(lab/'shipped')),lab)
        require(re.fullmatch(r'[A-Za-z0-9_-]{40}',writer),'Scoped key absent')
        sql(migration)
        sql('VACUUM ANALYZE alerts')
        with closing(mixed.connect(lab,'postgres')) as adm,adm.cursor() as ddl:
            ddl.execute('ALTER DATABASE sample RENAME TO active')
        with closing(mixed.connect(lab,'active')) as mon,mon.cursor() as cur:
            with load.server(lab,env,'after',keys['admin']) as (port,_):
                record=measurement(lab,env,cur,keys,controls,port,mode)
                markers,tokens,cut=add_cutoff(lab,cur,keys,writer,port,record)
            recovered=restore_and_verify(lab,env,keys,writer,build,markers,tokens,cut,cur,record['backup']) if record['backup'] else None
    record.pop('original')
    return {'mode':mode,'postgres':version,'history_oracles':controls,'fence':cut,'restore':recovered,**record}


def run(base,smoke):
    os.environ['FASTPATH_PG_BINDIR']=str(PG)
    build=base/'build'
    build.mkdir()
    digest,queries,_=prepare(build,PRODUCT,False)
    migration=(build/'projected/alerta/sql/indexed_history.sql').read_text()
    phases=[]
    orders=(('mixed_backup',),) if smoke else (MODES,tuple(reversed(MODES)))
    for cycle, order in enumerate(orders,1):
        for mode in order:
            with TemporaryDirectory(prefix='fp-backup-') as private:
                sample=one(Path(private),build,queries,migration,mode)
            phases.append(dict(cycle=cycle,**sample))
            print(f'Qualified {cycle} {mode}',file=sys.stderr,flush=True)
    return {'application':PRODUCT,'wheel_sha256':digest,'harness':http.resolve_commit('HEAD'),
            'rows':load.ROWS,'rates':load.RATES,'schedule_seconds':load.DURATION,'backup_launch_second':BACKUP_START,
            'maximum_backup_KiB_per_second':CAP,'checkpoint_option':'fast','scope':'one primary, same-host separate restored instance',
            'smoke':smoke,'request_columns':['nominal_slot','start_ms_after_epoch','wire_ms'],'phases':phases}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.add_argument('--smoke',action='store_true')
    args=parser.parse_args()
    with TemporaryDirectory(prefix='fp-backup-build-') as folder:
        print(json.dumps(run(Path(folder),args.smoke),separators=(',',':')))
