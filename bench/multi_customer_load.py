"""Choose queue index layouts with desk latency and live sender write costs on the same clone."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import argparse
import json
import math
import os
from pathlib import Path
import sys
import time
from tempfile import TemporaryDirectory

import psycopg2
sys.path.insert(0,str(Path(__file__).resolve().parent))
import multi_customer_queue as joint
from essential_receivers import PROFILE
from operator_browser import lab_api
from operator_shift import request
from pool_matrix import command, db_url, matrix

GLOBAL='CREATE INDEX queue_global_order ON alerts(last_receive_time DESC,id DESC)'
LAYOUTS={'none':[], 'global':[GLOBAL], 'tenant':[joint.INDEX], 'both':[GLOBAL,joint.INDEX]}
ARMS=(('none',False),('global',False),('tenant',False),('tenant',True),('both',False),('both',True))
ROLES=('older_customers','scattered_customers')
joint.SCOPES.update(older_customers=['old01','old02'],
                    scattered_customers=[f'rare{i:02}' for i in range(8)])
RATE=16  # four operation streams, each at this rate


def writes(port,key,route,sequence):
    if route=='zabbix':
        path='/webhooks/zabbix'
        body={'host':'joint-zabbix','trigger_id':'42','event_id':str(1000+sequence),'event_value':1,'event_nseverity':5}
    else:
        path='/webhooks/generic/veeam'
        body={'object':{'name':'joint-generic'},'alarm':'Backup','state':'Error'}
    status,doc=request(port,key,'POST',path,body)
    row=doc.get('alert',{})
    if (status!=201 or row.get('customer')!='ingest' or doc.get('id')!=row.get('id') or
            row.get('resource')!='joint-'+route or row.get('duplicateCount')!=sequence or row.get('repeat') is not (sequence>0)):
        raise ValueError('Sender receipt or tenant did not match its slot')
    if route=='zabbix' and row['attributes']['zabbixEventId']!=str(1000+sequence):
        raise ValueError('Incorrect provider event ID')
    return row['id'], row['lastReceiveId']


def load(port,auth,truth,start,seconds,name):
    sender=name not in ROLES
    n=RATE*seconds
    timestamps=[]
    receipts=[]
    parent=None
    for index in range(n):
        due=start+index/RATE
        time.sleep(max(0,due-time.monotonic()))
        begin=time.monotonic()
        if not sender and begin>=due+1/RATE:
            continue
        if sender:
            ident,receipt=writes(port,auth[name],name,index+1)
            if parent is not None and parent!=ident:
                raise ValueError('Duplicate changed parent')
            parent=ident
            receipts.append(receipt)
        else:
            code,body,_=joint.get(port,auth[name],{'as-of':joint.CUTOFF,'page-size':10})
            if code!=200 or [(r['id'],r['customer']) for r in body['alerts']]!=truth[name] or not body['more']:
                raise ValueError('Desk membership, ordering or lookahead changed')
        finished=time.monotonic()
        timestamps.append((index,round((begin-start)*1000,3),round((finished-start)*1000,3),round((finished-due)*1000,3)))
    if sender and len(set(receipts))!=n:
        raise ValueError('Missing unique sender confirmation')
    ordered=sorted(s[3] for s in timestamps)
    return {'offered':n,'completed':len(ordered),'p50_ms':ordered[math.ceil(.50*len(ordered))-1],
            'p95_ms':ordered[math.ceil(.95*len(ordered))-1],'p99_ms':ordered[math.ceil(.99*len(ordered))-1],
            'timings_ms':timestamps,'parent':parent,'last':receipts[-1] if receipts else None}


def run(args,lab,env,admin,cmd,sql,base,source):
    sql('seed',f"""UPDATE alerts SET customer=CASE
                    WHEN n<={args.rows // 64} THEN CASE WHEN n%2=0 THEN 'old01' ELSE 'old02' END
                    WHEN n%43=0 THEN 'rare'||lpad(((n/43)%8)::text,2,'0')
                    ELSE 'active' END,
               last_receive_time=timestamp '2020-01-01'+(n/32)*interval '1 minute'
               FROM (SELECT id AS row_id, substring(resource FROM 6)::integer AS n FROM alerts) fixture
               WHERE id=row_id; VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as conf:
        conf.write(f"\nCUSTOMER_VIEWS=True\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\nFASTPATH_MULTI_CUSTOMER_QUEUE=os.environ.get('JOINT_DESK')=='yes'\nFASTPATH_INBOUND_PROFILES={PROFILE!r}\n")
    auth={name:'Bearer '+joint.token(env,name) for name in ROLES}
    for route in ('zabbix','generic'):
        auth[route]=command([str(Path(sys.executable).parent/'alertad'),'key','--force','--username','bench@example.invalid',
                             '--scope','write:webhooks','--scope','read:alerts','--customer','ingest','--duration','14400'],
                            dict(env,DATABASE_URL=db_url('seed',lab)),lab)
    assert len(set(auth.values()))==4
    runs=[]
    for rep in range(args.repetitions):
        order=ARMS if rep==0 else tuple(reversed(ARMS)) if rep==1 else ARMS[3:]+ARMS[:3]
        for layout,on in order:
            cmd('createdb','-T','seed','sample')
            uri=db_url('sample',lab)
            try:
                for ddl in LAYOUTS[layout]:
                    sql('sample',ddl)
                sql('sample','VACUUM ANALYZE alerts')
                with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn,conn.cursor() as cur:
                    conn.autocommit=True
                    truth={role:joint.oracle(cur,joint.SCOPES[role])[:10] for role in ROLES}
                    depth = {}
                    for name in ROLES:
                        boundary = truth[name][-1][0]
                        cur.execute("""SELECT count(*) FROM alerts WHERE (last_receive_time,id) >=
                            (SELECT last_receive_time,id FROM alerts WHERE id=%s)""",(boundary,))
                        depth[name] = cur.fetchone()[0]
                    cur.execute("SELECT relname,pg_relation_size(oid) FROM pg_class WHERE relname IN ('queue_global_order','queue_order')")
                    sizes=dict(cur.fetchall())
                app_env=dict(env,JOINT_DESK='yes' if on else 'no',GUNICORN_CMD_ARGS='--no-control-socket')
                with lab_api(lab/'candidate',lab,app_env,admin,uri) as port:
                    for role in ROLES:
                        joint.get(port,auth[role],{'as-of':joint.CUTOFF,'page-size':10})
                    parents={s:writes(port,auth[s],s,0)[0] for s in ('zabbix','generic')}
                    lsn=sql('sample','CHECKPOINT; SELECT pg_current_wal_insert_lsn()')
                    start=time.monotonic()+.5
                    with ThreadPoolExecutor(max_workers=4) as executor:
                        tasks={name:executor.submit(load,port,auth,truth,start,args.seconds,name) for name in auth}
                        res={name:future.result() for name,future in tasks.items()}
                    elapsed=time.monotonic()-start
                    written=int(sql('sample',f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{lsn}')::bigint"))
                actual=sql('sample',"SELECT resource,id,last_receive_id,duplicate_count FROM alerts WHERE customer='ingest' ORDER BY resource").splitlines()
                expected=sorted('|'.join(['joint-'+name,parents[name],res[name]['last'],str(res[name]['completed'])]) for name in parents)
                assert actual==expected and all(parents[k]==res[k]['parent'] for k in parents)
                runs.append({'layout':layout,'split':on,'repetition':rep+1,'seconds_observed':round(elapsed,3),
                             'wal_bytes':written,'index_bytes':sizes,'streams':res,'reconciled_sender_parents':len(expected),'global_rows_through_tenth':depth})
                print('Verified',layout,on,rep+1,file=sys.stderr,flush=True)
            finally:
                cmd('dropdb','sample')
    return {'driver':source,'rows':args.rows,'seconds':args.seconds,'rate_each':RATE,'postgres':cmd('postgres','--version'),
            'worker_threads_and_pool_slots':4,'samples':['slot','start_from_phase_ms','end_from_phase_ms','offer_to_result_ms'],'runs':runs}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',action='store_true',required=True)
    p.add_argument('--smoke',action='store_true');args=p.parse_args()
    args.rows,args.seconds,args.repetitions=(10000,3,1) if args.smoke else (100000,18,3)
    with TemporaryDirectory(prefix='fp-joint-load-') as path:
        print(json.dumps(matrix(Path(path),args,experiment=lambda *v:run(args,*v)),separators=(',',':')))
