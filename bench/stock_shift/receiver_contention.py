"""Eight authenticated real receivers sharing one alert, or updating eight separate alert parents."""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import UUID

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
from duplicates import CLIENTS, cpu_limits, sql_costs, worker_resources
from run import APP_CONFIG, FASTPATH, STOCK, command, db_url, ensure, matrix, request, summary, worker

ACK_TEXT = 'receiver contention operator ACK'
PROFILE = {'veeam': {'fields': {'resource':'object.name','event':'alarm','severity':'state','text':'message'},
                     'severities': {'Error':'major','OK':'normal'}, 'service':'Backup'}}
COLUMNS = ('client','sequence','started_ms','ended_ms','http','receipt','duplicate_count','status','ack_history','valid_payload')


def key(lab,env,rig,customer,scopes):
    args = [str(rig/'fastpath/venv/bin/alertad'),'key','--force','--username','bench@example.invalid',
            *[part for scope in scopes for part in ('--scope',scope)],'--customer',customer,'--duration','14400']
    result = command(args, dict(env,DATABASE_URL=db_url('seed',lab)),lab)
    ensure(re.fullmatch(r'[A-Za-z0-9_-]{40}', result), 'Missing disposable scoped key')
    return result


def marker(client,sequence):
    return f'provider-{client}-{sequence}'


def receive(port, credential, route, resource, client, sequence, *, clear=False):
    text = marker(client,sequence)
    if route == 'zabbix':
        eid = str((client+10)*1000000+sequence)
        path = '/webhooks/zabbix'
        data = {'host':resource,'trigger_id':'7','event_id':eid,'event_value':int(not clear),
                'event_nseverity':4,'text':text}
    else:
        path = '/webhooks/generic/veeam'
        data = {'object':{'name':resource},'alarm':'Backup','state':'OK' if clear else 'Error','message':text}
    code, doc = request(port,credential,'POST',path,data)
    row = doc.get('alert',{}) if isinstance(doc,dict) else {}
    ok = (code==201 and doc.get('status')=='ok' and doc.get('id')==row.get('id') and row.get('text')==text
          and row.get('event')==('zabbix.trigger.7' if route=='zabbix' else 'Backup')
          and row.get('resource')==resource and row.get('severity')==('normal' if clear else 'major'))
    if route=='zabbix':
        ok = ok and row.get('attributes',{}).get('zabbixEventId')==eid
    return code,row,ok


def histories(row):
    return sum(e.get('text')==ACK_TEXT and e.get('type')=='ack' for e in row.get('history',[]))


def client_stream(start,seconds,port,credential,route,resource,parent,client):
    sleep(max(0,start-monotonic()))
    out = []
    while monotonic() < start+seconds:
        seq=len(out)+1
        begin=monotonic()
        try:
            code,row,valid=receive(port,credential,route,resource,client,seq)
        except (OSError, ValueError) as exc:
            code,row,valid=type(exc).__name__,{},False
        end=monotonic()
        receipt=row.get('lastReceiveId')
        try:
            uuid_ok = str(UUID(receipt))==receipt
        except (ValueError,AttributeError,TypeError):
            uuid_ok = False
        valid = bool(valid and uuid_ok and row.get('id')==parent and row.get('customer')=='sender'
                     and row.get('repeat') is True)
        out.append([client,seq,round(1000*(begin-start),3),round(1000*(end-start),3),code,receipt,
                    row.get('duplicateCount'),row.get('status'),histories(row),valid])
    return out


def ack(start,seconds,port,credential,parent):
    sleep(max(0,start+seconds/2-monotonic()))
    begin=monotonic()
    try:
        code,doc=request(port,credential,'PUT',f'/alert/{parent}/action',{'action':'ack','text':ACK_TEXT})
        accepted=doc.get('status')=='ok'
    except (OSError,ValueError) as exc:
        code,accepted=type(exc).__name__,False
    finished=monotonic()
    try:
        read_code,readback=request(port,credential,'GET',f'/alert/{parent}')
        row=readback.get('alert',{})
    except (OSError,ValueError) as exc:
        read_code,row=type(exc).__name__,{}
    return {'http':code,'accepted':accepted,'begin_ms':round(1000*(begin-start),3),
            'end_ms':round(1000*(finished-start),3),'read_http':read_code,
            'confirmed_ms':round(1000*(monotonic()-start),3),
            'status':row.get('status'),'history':histories(row),'target_ok':row.get('id')==parent}


def sample_locks(lab,env,start,seconds):
    events=Counter()
    stages=Counter()
    peak=blocked_ticks=samples=0
    with closing(psycopg2.connect(db_url('postgres',lab),user=env['PGUSER'],password=env['PGPASSWORD'])) as conn,conn.cursor() as cur:
        conn.autocommit=True
        deadline=start
        while deadline < start+seconds:
            sleep(max(0,deadline-monotonic()))
            cur.execute("""SELECT wait_event_type,wait_event,
              CASE WHEN query ILIKE 'UPDATE alerts%' THEN 'alert update'
                   WHEN query ILIKE '%FROM alerts%' AND query ILIKE '%FOR%UPDATE%' THEN 'alert row lock'
                   WHEN query ~* '\\mkeys\\M' THEN 'credential'
                   WHEN query ~* '\\mmetrics\\M' THEN 'metrics'
                   ELSE 'other' END AS stage,count(*)
              FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND datname='sample'
              AND backend_type='client backend' AND state='active'
              GROUP BY 1,2,3""")
            locks=0
            for kind,event,stage,n in cur:
                if kind=='Lock':
                    locks+=n
                    events[event]+=n
                    stages[stage]+=n
            peak=max(peak,locks)
            blocked_ticks+=int(locks>0)
            samples+=1
            deadline=max(deadline+.05,monotonic())
    return {'samples':samples,'sample_interval_ms':50,'ticks_with_lock_wait':blocked_ticks,
            'peak_waiting_backends':peak,'lock_backend_samples_by_event':dict(events),
            'lock_backend_samples_by_statement':dict(stages)}


def state(cur):
    cur.execute("""SELECT resource,customer,id,duplicate_count,last_receive_id,status,severity,text,
            (SELECT count(*) FROM unnest(history) h WHERE h.type='ack' AND h.text=%s),
            cardinality(history),attributes->>'zabbixEventId'
            FROM alerts WHERE customer IN ('sender','foreign') ORDER BY customer,resource""",(ACK_TEXT,))
    keys=('resource','customer','id','duplicates','receipt','status','severity','text','acks','history_len','zabbix_event')
    return [dict(zip(keys,r)) for r in cur]


def reconcile(rows, streams, keys, ack_result, seeds, target, route):
    failures=Counter()
    def check(ok, reason):
        if not ok:
            failures[reason]+=1
    relevant={r['resource']:r for r in rows if r['customer']=='sender'}
    check(set(relevant)==set(seeds),'parent membership')
    receipt_set=set()
    completions=defaultdict(list)
    for lane in streams:
        previous=0
        for c,seq,begin,end,code,receipt,count,status,nack,valid in lane:
            if code!=201:
                failures['HTTP '+str(code)]+=1
                continue
            check(valid,'payload identity or scope')
            check(receipt not in receipt_set,'repeated receipt UUID')
            receipt_set.add(receipt)
            check(type(count) is int and count>previous,'non-increasing per-client count')
            if type(count) is int:
                previous=count
                completions[keys[c]].append((count,end,begin,receipt,c,seq,status,nack))
            if keys[c]==target and begin>ack_result['end_ms']:
                check(status=='ack' and nack==1,'later submitted duplicate lost ACK')
    check(ack_result['http']==200 and ack_result['accepted'] and ack_result['read_http']==200
          and ack_result['target_ok'] and ack_result['status']=='ack' and ack_result['history']==1,
          'operator ACK response or history')
    reordering={}
    for resource, parent in seeds.items():
        data=sorted(completions[resource])
        row=relevant.get(resource, {})
        counts=[r[0] for r in data]
        check(counts==list(range(1,len(data)+1)), 'gap or repeated database duplicate count')
        check(bool(data) and row.get('id')==parent and row.get('duplicates')==len(data),'durable parent or count')
        if data:
            n,end,beg,rid,c,seq,_,_=data[-1]
            check(row.get('receipt')==rid and row.get('text')==marker(c,seq),'highest count receipt or payload mismatch')
            if route=='zabbix':
                check(row.get('zabbix_event')==str((c+10)*1000000+seq),'highest-count Zabbix event mismatch')
        check(row.get('status')==('ack' if resource==target else 'open') and row.get('acks')==int(resource==target),
              'durable ACK state/history')
        if resource==target:
            check(any(r[2]>ack_result['end_ms'] for r in data),'no duplicate submitted after ACK')
            # A returned row with a later committed duplicate count must not undo a prior ACK.
            ack_counts=[r[0] for r in data if r[6]=='ack' and r[7]==1]
            if ack_counts:
                check(all(r[6]=='ack' and r[7]==1 for r in data if r[0]>min(ack_counts)),'ACK regressed in stored-count order')
        # A later count can reach the client first if requests overlap. A count
        # inversion between two nonoverlapping calls is a different observation.
        ends=sorted(data,key=lambda r:r[1])
        highest=cursor=arrival_inversions=0
        for r in ends:
            if r[0]<highest:
                arrival_inversions+=1
            highest=max(highest,r[0])
        highest=happens_before=0
        for r in sorted(data,key=lambda r:r[2]):
            while cursor<len(ends) and ends[cursor][1]<r[2]:
                highest=max(highest,ends[cursor][0])
                cursor+=1
            happens_before+=int(r[0]<=highest)
        check(happens_before==0,'nonoverlapping count inversion')
        reordering[resource]={'HTTP_completion_inversions':arrival_inversions,'nonoverlap_inversions':happens_before}
    return dict(failures),reordering


def measure(args,lab,env,credentials,cmd,sql,processes,parents,rep):
    route=args.route
    keys,desk,foreign=credentials
    cmd('createdb','-T','seed','sample')
    try:
        with worker('fastpath_native',lab,env,args.rig,keys[0],cmd,processes=processes,
                    threads=CLIENTS//processes,observe=True) as (port,pids):
            resources=['burst-'+str(i%parents) for i in range(CLIENTS)]
            target=resources[0]
            seeds={}
            for n,res in enumerate(dict.fromkeys(resources)):
                code,row,ok=receive(port,keys[n],route,res,-1,0)
                ensure(ok and code==201 and row['customer']=='sender' and row['duplicateCount']==0,'Invalid seed')
                seeds[res]=row['id']
            code,row,ok=receive(port,foreign,route,target,-2,0)
            ensure(ok and row['customer']=='foreign' and row['id']!=seeds[target],'Foreign fixture invalid')
            foreign_id=row['id']
            ensure(request(port,desk,'GET','/alert/'+foreign_id)[0]==404 and
                   request(port,foreign,'GET','/alert/'+seeds[target])[0]==404,'Foreign read visible')
            with closing(psycopg2.connect(db_url('sample',lab),user=env['PGUSER'],password=env['PGPASSWORD'])) as conn,conn.cursor() as cur:
                conn.autocommit=True
                before=state(cur)
                sql('sample','CHECKPOINT; SELECT pg_stat_statements_reset()')
                cur.execute('SELECT pg_current_wal_insert_lsn()')
                wal_start=cur.fetchone()[0]
                worker_before=worker_resources(pids)
                start=monotonic()+.30
                with ThreadPoolExecutor(CLIENTS+2) as pool:
                    streams=[pool.submit(client_stream,start,args.seconds,port,keys[i],route,resource,seeds[resource],i)
                             for i,resource in enumerate(resources)]
                    action=pool.submit(ack,start,args.seconds,port,desk,seeds[target])
                    observer=pool.submit(sample_locks,lab,env,start,args.seconds)
                    data=[s.result() for s in streams]
                    ack_result,locks=action.result(),observer.result()
                worker_after=worker_resources(pids)
                elapsed=max(r[3] for stream in data for r in stream)/1000
                cur.execute('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)::bigint',(wal_start,))
                wal=cur.fetchone()[0]
                costs=sql_costs(sql)
                after=state(cur)
                failures,reordering=reconcile(after,data,resources,ack_result,seeds,target,route)
                recovery=[]
                for i in (0,1):
                    code,row,ok=receive(port,keys[0],route,target,9,i,clear=True)
                    recovery.append({'http':code,'same_parent':row.get('id')==seeds[target],'valid_payload':ok,
                                     'status':row.get('status'),'count':row.get('duplicateCount'),'acks':histories(row),
                                     'receipt':row.get('lastReceiveId')})
                final=state(cur)
                if not all(r['http']==201 and r['same_parent'] and r['valid_payload'] and r['status']=='closed'
                           and r['count']==i and r['acks']==1 for i,r in enumerate(recovery)):
                    failures['post-storm recovery or normal duplicate']=1
                fresh=next((r for r in final if r['id']==seeds[target]),{})
                if fresh.get('status')!='closed' or fresh.get('receipt')!=recovery[-1]['receipt'] or fresh.get('acks')!=1:
                    failures['durable post-storm recovery']=1
                if [r for r in before if r['id']==foreign_id]!=[r for r in final if r['id']==foreign_id]:
                    failures['foreign state changed']=1
                if [r for r in after if r['id']!=seeds[target]]!=[r for r in final if r['id']!=seeds[target]]:
                    failures['recovery changed peer']=1
            successes=[r for lane in data for r in lane if r[4]==201]
            return {'rep':rep,'processes':processes,'threads':CLIENTS//processes,'parents':parents,'seeds':seeds,
                    'route':route,'elapsed_seconds':elapsed,'http_201':len(successes),'attempts':sum(map(len,data)),
                    'quality_failures':failures,'HTTP_201_ms':summary([r[3]-r[2] for r in successes]),
                    'reconciled_per_second':round(len(successes)/elapsed,3) if not failures else None,
                    'completion_order':reordering,'ack':ack_result,'lock_waits':locks,'statement_costs':costs,
                    'wal_bytes':wal,'worker_cpu_seconds':[round((worker_after[p][0]-worker_before[p][0])/os.sysconf('SC_CLK_TCK'),3) for p in pids],
                    'before':before,'after_storm':after,'recovery':recovery,'after_recovery':final,'requests':data}
    finally:
        cmd('dropdb','sample')


def trial(args,lab,env,unused,cmd,sql,stock,harness):
    (lab/'installed_app.py').write_text(APP_CONFIG)
    with (lab/'conf.py').open('a') as f:
        f.write(f"\nCUSTOMER_VIEWS=True\nFWD_DESTINATIONS=[]\nBASE_URL='https://shift.invalid'\nFASTPATH_INBOUND_PROFILES={PROFILE!r}\n")
    sql('seed',"ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-w','-l',lab/'pg.log','restart')
    sql('seed','CREATE EXTENSION pg_stat_statements; VACUUM ANALYZE alerts')
    keys=[key(lab,env,args.rig,'sender',['write:webhooks','read:alerts']) for i in range(CLIENTS)]
    desk=key(lab,env,args.rig,'sender',['write:alerts','read:alerts'])
    foreign=key(lab,env,args.rig,'foreign',['write:webhooks','read:alerts'])
    ensure(len(set(keys+[desk,foreign]))==10,'Credential isolation failed')
    arms=[(1,1),(4,8),(1,8),(4,1)]
    observations=[]
    for rep in range(1,args.repetitions+1):
        for p,n in (arms if rep==1 else reversed(arms)):
            arm=measure(args,lab,env,(keys,desk,foreign),cmd,sql,p,n,rep)
            print('Completed',rep,p,n,'checked',arm['http_201'],'faults',arm['quality_failures'],file=sys.stderr,flush=True)
            observations.append(arm)
    wheel,=(args.rig/'fastpath/wheels').glob('*.whl')
    return {'harness':harness,'product':FASTPATH,'wheel_sha256':sha256(wheel.read_bytes()).hexdigest(),
            'postgres':cmd('postgres','--version'),'cpu':cpu_limits(),'duration':args.seconds,'rows':args.rows,
            'columns':COLUMNS,'route':args.route,'arms':observations}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',required=True,action='store_true')
    parser.add_argument('--rig',type=Path,required=True)
    parser.add_argument('--route',choices=('generic','zabbix'),required=True)
    parser.add_argument('--smoke',action='store_true')
    args=parser.parse_args()
    args.rows,args.seconds,args.repetitions=(1000,3,1) if args.smoke else (100000,20,2)
    with TemporaryDirectory(prefix='fp-receiver-storm-') as d:
        print(json.dumps(matrix(Path(d),args,experiment=lambda *v:trial(args,*v),baseline=STOCK),separators=(',',':')))
