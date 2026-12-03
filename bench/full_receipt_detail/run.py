"""Compare installed full Alerta detail by parent ID and alias under exact per-customer scope."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing,contextmanager
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory
from time import perf_counter, time
from uuid import NAMESPACE_DNS, uuid5

import jwt
import psycopg2

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from pool_matrix import command, daemon, db_url, matrix, row_id, wait_ready

AUD='receipt-test.invalid'
UPSTREAM='50e3d49655e14a2361341871901b9a23a8a99658c1c93316a636f8585ab3e2df'
CONTROL='144e0ea3c7ee97170b113f4a35c777376ce985e1'
CANDIDATE='419d1e6d0644de0fa85feab86f302b3ed15ed43c'
PREVIOUS='61979cd794cfe5795d62fcbb3a5cda1549f105c1'
ARMS=[('upstream','base',False),('upstream','trgm',False),('control','base',False),
      ('control','trgm',False),('candidate','sparse',False),('candidate','sparse',True)]
TRGM=[('lab_detail_id_trgm','CREATE INDEX lab_detail_id_trgm ON alerts USING gin(id gin_trgm_ops)'),
      ('lab_detail_receipt_trgm','CREATE INDEX lab_detail_receipt_trgm ON alerts USING gin(last_receive_id gin_trgm_ops)')]
PREFIX_DDL=Path(__file__).resolve().parents[2]/'sql'/'receipt-detail-indexes.sql'


def must(test,message):
    if not test: raise ValueError(message)


def uid(name):
    return str(uuid5(NAMESPACE_DNS,'lab.receipt.invalid/'+name))


def auth(env,scope):
    now=int(time())
    return 'Bearer '+jwt.encode(dict(sub='fixture-'+scope,typ='Bearer',iss='https://lab.invalid',
        preferred_username=scope+'@example.invalid',aud=AUD,iat=now,nbf=now,exp=now+7200,
        customers=[] if scope=='all' else [scope],scope='read:alerts write:alerts'),env['SECRET_KEY'],algorithm='HS256')


def req(port,key,method,path,body=None):
    headers={'Accept-Encoding':'identity','Content-Type':'application/json'}
    if key: headers['Authorization']=key
    with closing(HTTPConnection('127.0.0.1',port,timeout=20)) as conn:
        start=perf_counter()
        conn.request(method,path,body=None if body is None else json.dumps(body),headers=headers)
        r=conn.getresponse()
        raw=r.read(2**20+1)
        elapsed=1000*(perf_counter()-start)
    must(len(raw)<=2**20,'Body too large')
    return r.status,json.loads(raw),round(elapsed,3)


@contextmanager
def server(lab,env,uri,rig,arm,flag,custom=False):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        sock.listen(32)
        port=sock.getsockname()[1]
        gun=rig/arm/'venv/bin/gunicorn'
        args=[gun,'--workers','1','--threads','4','--bind',f'fd://{sock.fileno()}','detail_app:create_app()']
        app_env=dict(env,DATABASE_URL=uri,DETAIL_ARM=arm,DETAIL_FLAG='1' if flag else '0',DETAIL_CUSTOM='1' if custom else '0')
        with daemon(args,app_env,lab,lab/'detail.log',(sock.fileno(),)) as proc:
            wait_ready(proc,lambda:req(port,None,'GET','/alert/'+uid('none'))[0]==401)
            yield port


def setup(lab,sql):
    (lab/'detail_app.py').write_text("""import os,sys
from pathlib import Path
import alerta
def create_app():
    if not Path(alerta.__file__).resolve().is_relative_to(Path(sys.prefix)): raise AssertionError('Expected installed wheel')
    if os.environ['DETAIL_ARM']=='upstream':
        from alerta.app import create_app as factory
    else:
        from alerta.fastpath import create_app as factory
    app=factory()
    if os.environ['DETAIL_CUSTOM']=='1':
        from alerta.app import db
        prev=db.get_alert
        def custom_get(identifier,customers=None):
            row=prev(identifier,customers)
            return row._replace(text='site-detail-redacted') if row else row
        db.get_alert=custom_get
    return app
""")
    with (lab/'conf.py').open('a') as f:
        f.write(f"\nCUSTOMER_VIEWS=True\nBASE_URL='https://desk.invalid'\nOAUTH2_CLIENT_ID={AUD!r}\n"
                "FASTPATH_RECEIPT_ID_DETAIL=os.environ.get('DETAIL_FLAG')=='1'\nFASTPATH_POOL_SIZE=4\n")
    sql('seed','ALTER SYSTEM SET shared_preload_libraries=\'pg_stat_statements\'')
    sql('seed',"DROP INDEX alerts_id_pattern; UPDATE alerts SET customer=CASE WHEN substring(resource from 6)::int%5=0 THEN 'west' ELSE 'east' END; VACUUM ANALYZE alerts;")


def fixtures(cur):
    r=uid('receipt')
    long_id=uid('long')
    changed_long=uid('long-receipt')
    unusual=uid('uppercase')
    stale=uid('never')
    shared=uid('shared')
    east_alias=uid('masked-east')
    west_primary=east_alias
    duplicates=uid('multiple')
    data=[
        ('recent',uid('recent-parent'),'east',r),('bad-id',long_id+'.site','east',long_id+'.site'),
        ('bad-receipt',uid('long-receipt-parent'),'east',changed_long.upper()+'.sender'),
        ('upper-id',unusual.upper(),'east',unusual.upper()),('custom','desk-import-id.legacy','east','desk-import-id.legacy'),
        ('same-parent',uid('double-hit').upper(),'east',uid('double-hit').upper()+'.custom'),
        ('visible-shadow',uid('masked-parent'),'east',east_alias),('foreign-primary',west_primary,'west',west_primary),
        ('foreign-only',uid('west-parent'),'west',uid('west-only')),('east-shared',uid('shared-east'),'east',shared),
        ('west-shared',uid('shared-west'),'west',shared),('tie-1',uid('ambiguous-one'),'east',duplicates),
        ('tie-2',uid('ambiguous-two'),'east',duplicates),('priority',uid('priority'),'east',uid('priority')),
        ('priority-other',uid('priority-other'),'east',uid('priority'))]
    for name,identifier,tenant,alias in data:
        cur.execute("""INSERT INTO alerts SELECT (jsonb_populate_record(NULL::alerts,to_jsonb(a)||jsonb_build_object(
             'id',%s::text,'last_receive_id',%s::text,'resource',%s::text,'customer',%s::text,
             'last_receive_time','2025-10-01 00:00:00','text','Synthetic case detail'))).*
             FROM alerts a WHERE resource='node-1'""",(identifier,alias,name,tenant))
    return {
        'hot-primary':('east',row_id(1),[row_id(1)]),'latest-receipt':('east',r,[uid('recent-parent')]),
        'uppercase-input':('east',r.upper(),[uid('recent-parent')]),'stale-or-missing':('east',stale,[]),
        'stored-long-id':('east',long_id,[long_id+'.site']),'stored-long-receipt':('east',changed_long,[uid('long-receipt-parent')]),
        'stored-upper-id':('east',unusual,[unusual.upper()]),'custom-prefix':('east','desk-import-id',['desk-import-id.legacy']),
        'same-parent-two-arms':('east',uid('double-hit'),[uid('double-hit').upper()]),
        'short-legacy-regex':('east','desk-import-..',['desk-import-id.legacy']),
        'foreign-primary-decoy':('east',east_alias,[uid('masked-parent')]),
        'wrong-tenant':('east',uid('west-only'),[]),'scoped-shared':('east',shared,[uid('shared-east')]),
        'admin-ambiguous':('all',shared,[uid('shared-east'),uid('shared-west')]),
        'ambiguous-equal-receipt':('east',duplicates,[uid('ambiguous-one'),uid('ambiguous-two')]),
        'primary-precedence':('east',uid('priority'),[uid('priority'),uid('priority-other')]),
    }


def stats(cur):
    cur.execute("""SELECT query,calls,total_exec_time,shared_blks_hit+shared_blks_read,rows FROM pg_stat_statements
      WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())""")
    out={}
    for stmt,n,ms,blocks,rows in cur:
        text=' '.join(stmt.split())
        mark=('probe' if text.startswith('WITH detail_capability AS') else
              'regex' if text.startswith('SELECT * FROM alerts WHERE (id ~*') else
              'primary' if text.startswith('SELECT * FROM alerts WHERE id=') else None)
        if mark: out[mark]={'calls':n,'rows_per_call':round(rows/n,3),'sql_ms_per_call':round(ms/n,3),'buffers_per_call':round(blocks/n,2)}
    return out


def verify(port,keys,cur,cases,arm,flag,schema,digests,rep,n,custom=False):
    result={}
    for name,(role,ident,expected) in (cases.items() if not rep else reversed(cases.items())):
        samples=[]
        for i in range(n+1):
            if i==1: cur.execute('SELECT pg_stat_statements_reset()')
            code,body,elapsed=req(port,keys[role],'GET','/alert/'+ident)
            if expected:
                require_id=body.get('alert',{}).get('id')
                must(code==200 and body.get('total')==1 and require_id in expected and
                     (role=='all' or body['alert']['customer']==role),f'{name} scoped response {code} {require_id}')
                must(all(x in body['alert'] for x in ('history','rawData','attributes','correlate','lastReceiveId')),'Incomplete alert')
                if name=='primary-precedence' and arm!='upstream': must(require_id==ident,'Canonical primary lost precedence')
                if len(expected)==1 and not custom:
                    digest=sha256(json.dumps(body,sort_keys=True,separators=(',',':')).encode()).hexdigest()
                    must(digests.setdefault(name,digest)==digest,'Full matched alert changed '+name)
                if custom: must(body['alert']['text']=='site-detail-redacted','Site loader was bypassed')
            else:
                must(code==404 and 'alert' not in body,f'{name} expected scoped 404, got {code}')
                require_id=None
            if i: samples.append(elapsed)
        methods=stats(cur)
        if flag:
            # The custom loader and legacy short/regex IDs retain the original exact regex query.
            probe='probe' in methods
            expected_probe=not custom and name not in ('hot-primary','primary-precedence','custom-prefix','short-legacy-regex')
            must(probe==expected_probe,f'{name} expected alternate admitted={expected_probe}, stats={methods}')
            if expected_probe:
                expect_fallback=schema!='sparse' or len(expected)>1
                must(('regex' in methods)==expect_fallback,f'Wrong ambiguous/schema fallback on {name}: {methods}')
        else: must('probe' not in methods,'Feature ran without opt-in')
        result[name]={'ms':samples,'winner':require_id,'sql':methods}
    return result


def indexes(cur,layout):
    ddl=(TRGM if layout=='trgm' else (
        [('fastpath_detail_unusual_id',sql.strip()),('fastpath_detail_changed_receipt',sql2.strip())]
        if layout=='sparse' else []))
    out={}
    for name,stmt in ddl:
        start=perf_counter();cur.execute(stmt)
        elapsed=1000*(perf_counter()-start)
        cur.execute('SELECT pg_relation_size(%s),pg_get_indexdef(%s::regclass)',(name,name))
        size,definition=cur.fetchone()
        cur.execute('SELECT pg_get_indexdef(indexrelid,1,false),pg_get_expr(indpred,indrelid,false) FROM pg_index WHERE indexrelid=%s::regclass',(name,))
        expression,predicate=cur.fetchone()
        out[name]=dict(bytes=size,build_ms=round(elapsed,2),definition=definition,key=expression,predicate=predicate)
        if layout=='sparse':
            print('Verified index shape',name,expression,predicate,file=sys.stderr,flush=True)
    return out


sql,sql2=[v for v in ('\n'.join(line for line in PREFIX_DDL.read_text().splitlines() if not line.startswith('--'))).split(';') if v.strip()]


def lsn(cur):
    cur.execute('SELECT pg_current_wal_insert_lsn()::text')
    return cur.fetchone()[0]


def delta(cur,start):
    cur.execute('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)::bigint',(start,))
    return cur.fetchone()[0]


def clean_pending(cur,layout):
    flush={}
    if layout=='trgm':
        for name,_ in TRGM:
            pos=lsn(cur);t=perf_counter()
            cur.execute('SELECT gin_clean_pending_list(%s::regclass)',(name,))
            blocks=cur.fetchone()[0]
            flush[name]=dict(pages=blocks,wal_bytes=delta(cur,pos),ms=round(1000*(perf_counter()-t),2))
    return flush


def tracked_writes(cur,layout):
    cur.execute('CHECKPOINT')
    def counters():
        cur.execute("SELECT pg_stat_clear_snapshot()")
        cur.execute("SELECT n_tup_upd,n_tup_hot_upd FROM pg_stat_user_tables WHERE relname='alerts'")
        return cur.fetchone()
    before=counters()
    start=lsn(cur);t=perf_counter()
    cur.execute("""UPDATE alerts SET last_receive_id=md5('trial-change-'||id)::uuid::text,duplicate_count=duplicate_count+1
         WHERE resource LIKE 'node-%' AND substring(resource from 6)::int%83=0 RETURNING id""")
    ids=[r[0] for r in cur];ms=1000*(perf_counter()-t)
    cur.execute('SELECT pg_stat_force_next_flush()')
    after=counters()
    wal=delta(cur,start)
    flush=clean_pending(cur,layout)
    must(len(ids)==1204 and after[0]-before[0]==1204,'Controlled write accounting')
    return dict(rows=len(ids),ids_sha256=sha256(''.join(sorted(ids)).encode()).hexdigest(),wal_bytes=wal,
                ms=round(ms,2),hot_updates=after[1]-before[1],pending_cleanup=flush)


def live(port,key,cur,layout):
    def send(k,i):
        identity=uid(f'desk-stream-{k}-{i}')
        body=dict(id=identity,resource=f'live-desk-{k}',event='CapacityTest',environment='Development',
                  service=['Operations'],severity='major',origin='fixture')
        code,data,_=req(port,key,'POST','/alert',body)
        alert=data.get('alert',{})
        must(code==201 and alert.get('customer')=='east' and alert.get('duplicateCount')==i and
             alert.get('id')==uid(f'desk-stream-{k}-0') and alert.get('lastReceiveId')==identity,'Live duplicate identity')
        return identity
    for k in range(4): send(k,0)
    clean_pending(cur,layout)
    cur.execute('CHECKPOINT')
    start=lsn(cur);t=perf_counter()
    def batch(k): return [send(k,i) for i in range(1,17)]
    with ThreadPoolExecutor(4) as pool: confirmed=list(pool.map(batch,range(4)))
    elapsed=perf_counter()-t
    bytes_written=delta(cur,start)
    flush=clean_pending(cur,layout)
    for k,receipts in enumerate(confirmed):
        cur.execute('SELECT id,duplicate_count,last_receive_id FROM alerts WHERE resource=%s AND customer=%s',(f'live-desk-{k}','east'))
        must(cur.fetchall()==[(uid(f'desk-stream-{k}-0'),16,receipts[-1])],'Persisted live receipt')
        for alias,expected_code in ((receipts[-1],200),(receipts[-2],404)):
            code,body,_=req(port,key,'GET','/alert/'+alias)
            must(code==expected_code and (code==404 or body['alert']['lastReceiveId']==alias),'Stale or current live linked record')
    return dict(accepted=64,elapsed_s=round(elapsed,3),per_s=round(64/elapsed,2),wal_bytes=bytes_written,
                persisted_parents=4,confirmed_current=4,stale_404=4,pending_cleanup=flush)


def run(args,lab,env,admin,cmd,sqlfn,unused,driver):
    setup(lab,sqlfn)
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sqlfn('seed','CREATE EXTENSION pg_stat_statements; CREATE EXTENSION pg_trgm')
    def connect(db):
        c=psycopg2.connect(db_url(db,lab),user=env['PGUSER'],password=env['PGPASSWORD'])
        c.autocommit=True;return c
    with closing(connect('seed')) as c,c.cursor() as cur: cases=fixtures(cur)
    sqlfn('seed','VACUUM ANALYZE alerts')
    keys={r:auth(env,r) for r in ('east','west','all')}
    samples=[];negative={};digests={};winning={}
    densities=[('rare',199,1),('frequent',197,39)] if not args.dense else [('frequent',197,39),('dense',101,96)]
    for label,mod,hits in densities:
        base='seed_'+label
        cmd('createdb','-T','seed',base)
        sqlfn(base, f"UPDATE alerts SET last_receive_id=md5('seed-receipt-'||id)::uuid::text,duplicate_count=4 WHERE resource LIKE 'node-%' AND substring(resource from 6)::int%{mod}<{hits}; VACUUM ANALYZE alerts;")
        with closing(connect(base)) as c,c.cursor() as cur:
            cur.execute('SELECT count(*),count(*) FILTER(WHERE id IS DISTINCT FROM last_receive_id) FROM alerts')
            population=cur.fetchone()
        for rep in range(2):
            for arm,layout,flag in (ARMS if rep==0 else reversed(ARMS)):
                cmd('createdb','-T',base,'sample')
                try:
                    uri=db_url('sample',lab)
                    with closing(connect('sample')) as c,c.cursor() as cur:
                        ix=indexes(cur,layout)
                        cur.execute('VACUUM ANALYZE alerts')
                        if not negative and layout=='base':
                            with server(lab,env,uri,args.rig,'candidate',True) as port:
                                negative['missing-index']=verify(port,keys,cur,{'latest-receipt':cases['latest-receipt']},'candidate',True,'base',{},0,1)
                        if 'custom-loader' not in negative and flag:
                            with server(lab,env,uri,args.rig,arm,flag,custom=True) as port:
                                negative['custom-loader']=verify(port,keys,cur,{'latest-receipt':cases['latest-receipt']},arm,flag,layout,{},0,1,True)
                        with server(lab,env,uri,args.rig,arm,flag) as port:
                            digest_set=digests.setdefault(label,{})
                            result=verify(port,keys,cur,cases,arm,flag,layout,digest_set,rep,5)
                            if arm=='candidate':
                                # Same physical layout and same fallback query: record any changed ambiguous winner.
                                for target in ('admin-ambiguous','ambiguous-equal-receipt','primary-precedence'):
                                    expected=winning.setdefault((label,rep,target),result[target]['winner'])
                                    must(result[target]['winner']==expected,'Ambiguous fallback returned a different row')
                            arrivals=live(port,keys['east'],cur,layout)
                        changes=tracked_writes(cur,layout)
                        samples.append(dict(label=label,population=population,arm=arm,layout=layout,enabled=flag,rep=rep+1,
                                            index=ix,detail=result,sender=arrivals,writes=changes))
                finally: cmd('dropdb','sample')
                print('Qualified',label,rep+1,arm,layout,flag,file=sys.stderr,flush=True)
    wheels={}
    for app in ('upstream','control','candidate'):
        path,=(args.rig/app/'wheels').glob('*.whl')
        wheels[app]={'file':path.name,'bytes':path.stat().st_size,'sha256':sha256(path.read_bytes()).hexdigest()}
    must(wheels['upstream']['sha256']==UPSTREAM,'Wrong released wheel')
    return dict(driver=driver,control=CONTROL,candidate=CANDIDATE,wheels=wheels,pg=cmd('postgres','--version'),
                cpus=len(os.sched_getaffinity(0)),rows=args.rows,full_body_digests=digests,negative=negative,samples=samples)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',required=True,action='store_true');p.add_argument('--rig',required=True,type=Path)
    p.add_argument('--dense',action='store_true',help='qualify 20% and 95% changed receipts instead of 0.5% and 20%')
    args=p.parse_args();args.rows=100000
    with TemporaryDirectory(prefix='fp-receipt-') as lab:
        print(json.dumps(matrix(Path(lab),args,experiment=lambda *v:run(args,*v)),separators=(',',':')))
