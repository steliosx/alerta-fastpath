"""Cross PostgreSQL version and actual TOAST codec for real shallow/deep operator transitions."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from time import perf_counter, sleep, time
from uuid import uuid4

from indexed_history_product import http, prepare
import mixed_history_senders as mixed
import postgres_versions as engines
import sustained_render as load


TARGETS = 240
CELLS = [('18', 'pglz'), ('19', 'lz4'), ('18', 'lz4'), ('19', 'pglz')]
USER = 'bench@example.invalid'


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def walk_cpu(pid):
    # Include waited children (cutime/cstime) as well as each live child, so
    # closed client backends contribute along with persistent I/O workers.
    def read(pid):
        proc = Path('/proc') / str(pid)
        parts = (proc/'stat').read_text().rsplit(')', 1)[1].split()
        children = (proc/'task'/str(pid)/'children').read_text().split()
        return [int(p) for p in parts[11:15]], children
    ticks, children = read(pid)
    user, system = ticks[0]+ticks[2], ticks[1]+ticks[3]
    for child in children:
        child_user, child_sys = walk_cpu(int(child))
        user += child_user
        system += child_sys
    return user, system


def proc_tree_ticks(pid):
    for _ in range(20):
        try:
            return walk_cpu(pid)
        except (FileNotFoundError, ProcessLookupError):
            sleep(.005)
    raise ValueError('Could not capture private PostgreSQL process tree')


def enable_private_codec(sql, codec):
    require(codec in ('pglz','lz4'), 'Unexpected storage codec')
    sql(f"ALTER SYSTEM SET default_toast_compression = '{codec}'; ALTER SYSTEM SET jit = 'off'; SELECT pg_reload_conf();")
    for _ in range(20):
        if sql("SELECT current_setting('default_toast_compression') || ',' || current_setting('jit')") == codec+',off':
            return
        sleep(.1)
    raise ValueError('Private postmaster did not apply requested settings')


def write_key(lab, env):
    key = http.command([str(Path(sys.executable).parent/'alertad'), 'key', '--force', '--username', USER,
                        '--scope', 'write:alerts', '--scope', 'read:alerts', '--customer', 'acme', '--duration', '10800'],
                       dict(env, PYTHONPATH=str(lab/'shipped')), lab)
    require(re.fullmatch(r'[A-Za-z0-9_-]{40}', key), 'Missing scoped operator key')
    return key


def seed_storage(cur):
    cur.execute("""SELECT coalesce(pg_column_compression(history), 'uncompressed-or-null'),
                   count(*), sum(coalesce(pg_column_size(history),0))
                   FROM alerts GROUP BY 1 ORDER BY 1""")
    codecs = {name:[n,size] for name,n,size in cur.fetchall()}
    cur.execute("""SELECT pg_relation_size('alerts'),pg_table_size('alerts'),pg_indexes_size('alerts'),
                 pg_total_relation_size('alerts'),pg_total_relation_size(reltoastrelid)
                 FROM pg_class WHERE oid='alerts'::regclass""")
    return {'by_actual_history_codec':codecs, 'relation_bytes':dict(zip(
        ('heap_main','table_with_toast','indexes','total','toast_with_its_index'), cur.fetchone()))}


def shape_targets(cur, depth, codec):
    cur.execute("""CREATE TEMP TABLE chosen AS SELECT id FROM alerts WHERE customer='acme' AND cardinality(history)>=100
                   ORDER BY id LIMIT %s""", (TARGETS,))
    cur.execute('CREATE UNIQUE INDEX chosen_id ON chosen(id)')
    cur.execute('UPDATE alerts a SET history=a.history[1:%s] FROM chosen c WHERE c.id=a.id', (depth,))
    require(cur.rowcount == TARGETS, 'Missing deterministic scoped targets')
    cur.execute("""CREATE TEMP TABLE expected AS SELECT a.id,md5(a.history::text) AS original,
               md5((a.history[1:99])::text) AS retained FROM alerts a JOIN chosen c ON a.id=c.id""")
    cur.execute("""SELECT a.id, a.customer, cardinality(history), pg_column_compression(history),
               pg_column_size(history), octet_length(history::text), e.original
               FROM alerts a JOIN expected e ON a.id=e.id ORDER BY a.id""")
    rows=cur.fetchall()
    require(len(rows)==TARGETS and all((r[1],r[2])==('acme',depth) for r in rows),'Wrong targeted data')
    require(all(r[3]==(codec if depth==100 else None) for r in rows), 'Actual history storage method differs from plan')
    control = sha256(json.dumps([[r[0], r[-1]] for r in rows], separators=(',',':')).encode()).hexdigest()
    return [r[0] for r in rows], {'target_count':len(rows),'logical_sha256':control,
            'actual_codec':codec if depth==100 else 'uncompressed', 'stored_value_bytes':sum(r[4] for r in rows),
            'logical_text_bytes':sum(r[5] for r in rows)}


def put(port, key, ident, token, text):
    with closing(HTTPConnection('127.0.0.1',port,timeout=15)) as conn:
        start=perf_counter()
        conn.request('PUT','/operator/alerts/'+ident+'/ack',json.dumps({'action':'ack','text':text}),
                     {'Authorization':'Key '+key,'Idempotency-Key':token,'Content-Type':'application/json'})
        r=conn.getresponse()
        body=r.read()
        elapsed=1000*(perf_counter()-start)
        return r.status,json.loads(body),elapsed,len(body)


def traffic(port, key, ids, depth):
    def lane(identifiers):
        samples=[]
        for ident in identifiers:
            token='v2.'+str(int(time()))+'.'+str(uuid4())
            code,ack,ack_ms,ack_bytes=put(port,key,ident,token,'codec-ack')
            require(code==200 and ack.get('actionState')=='completed','Protected ACK did not complete')
            code,body,read_ms=http.wire_request(port,'/alert/'+ident,key)
            alert=json.loads(body).get('alert',{})
            entries=alert.get('history',[])
            require(code==200 and (alert.get('id'),alert.get('customer'),alert.get('status'))==(ident,'acme','ack')
                    and len(entries)==min(depth+1,100) and sum(e.get('type')=='ack' and e.get('text')=='codec-ack'
                    for e in entries)==1,'Scoped readback disagreed after ACK')
            samples.append([round(ack_ms,3),round(read_ms,3),ack_bytes,len(body)])
        return samples, (identifiers[-1],token)
    with ThreadPoolExecutor(4) as pool:
        jobs=[pool.submit(lane,ids[k::4]) for k in range(4)]
        outcomes=[j.result() for j in jobs]
    return [row for results,_ in outcomes for row in results],outcomes[0][1]


def phase(lab, env, keys, writer, cur, depth, codec, wal_mode=None):
    ids, before = shape_targets(cur,depth,codec)
    # Warm identical scoped read, worker, and authentication paths before the fence.
    with load.server(lab,env,'after',keys['admin']) as (port,pid):
        def warm(ident):
            status,body,_=http.wire_request(port,'/alert/'+ident,writer)
            require(status==200 and len(json.loads(body)['alert']['history'])==depth,'Warmup scope/history mismatch')
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(warm,ids[:8]))
        if wal_mode != 'after_reshape':
            cur.execute('CHECKPOINT')
        postmaster=int((lab/'pg/postmaster.pid').read_text().splitlines()[0])
        db_before=proc_tree_ticks(postmaster)
        worker_before=load.cpu_ticks(pid)
        fence=mixed.scalar(cur,'SELECT pg_current_wal_insert_lsn()')
        start=perf_counter()
        samples, last=traffic(port,writer,ids,depth)
        elapsed_ms=round(1000*(perf_counter()-start),3)
        end_lsn=mixed.scalar(cur,'SELECT pg_current_wal_insert_lsn()')
        wal=mixed.scalar(cur,'SELECT pg_wal_lsn_diff(%s,%s)::bigint',(end_lsn,fence))
        worker_after=load.cpu_ticks(pid)
        db_after=proc_tree_ticks(postmaster)
        ident, token = last
        code, result, _, _ = put(port, writer, ident, token, 'codec-ack')
        require(code==200 and result.get('actionState')=='completed','Exact ACK replay failed')
        code, result, _, _ = put(port, writer, ident, token, 'changed')
        require(code==409 and 'ack_intent_conflict' in result.get('errors',[]),'Changed replay was accepted')
        cur.execute("SELECT id FROM alerts WHERE customer='other' ORDER BY id LIMIT 1")
        foreign=cur.fetchone()[0]
        negative=http.wire_request(port,'/alert/'+foreign,writer)[0]
        require(negative==404,'Foreign parent was visible')
    cur.execute("""SELECT count(*), count(*) FILTER(WHERE status='ack' AND cardinality(history)=%s
             AND (history[1]).type='ack' AND (history[1]).text='codec-ack' AND md5((history[2:])::text)=e.retained),
             sum(pg_column_size(history)),min(pg_column_compression(history)), max(pg_column_compression(history))
             FROM alerts a JOIN expected e ON a.id=e.id""", (min(depth+1,100),))
    total,matched,after_bytes,first,last_codec=cur.fetchone()
    receipts=mixed.scalar(cur,"SELECT count(*) FROM fastpath_ack_receipts WHERE outcome='completed'")
    all_receipts=mixed.scalar(cur,'SELECT count(*) FROM fastpath_ack_receipts')
    require(total==matched==receipts==all_receipts==len(samples)==TARGETS and first==last_codec==(
            codec if depth==100 else None),'Stored history tail, physical codec or receipts disagree')
    if wal_mode:
        from postgres_compression_wal import inventory
        inspected = inventory(cur, fence, end_lsn, wal)
    else:
        inspected = None
    return {'wal_mode':wal_mode, 'wal_inventory':inspected, 'depth':depth,'targets':before,'samples':samples,'wall_ms':elapsed_ms,'wal_bytes':wal,
            'worker_ticks':[b-a for a,b in zip(worker_before,worker_after)],
            'postgres_tree_ticks':[b-a for a,b in zip(db_before,db_after)],'stored_history_bytes_after':after_bytes,
            'verified_history_tails':matched,'verified_receipts':receipts,'replay_http':200,
            'changed_replay_http':409,'foreign_read_http':negative}


def cell(lab, build, migration, major, codec, depths, wal_modes=(None,)):
    engines.setup(lab,build)
    os.environ['FASTPATH_PG_BINDIR']=f'/usr/lib/postgresql/{major}/bin'
    with http.cluster(lab) as (env,sql,version):
        enable_private_codec(sql,codec)
        require(int(sql('SHOW server_version_num'))==engines.NUMBERS[major], 'Server major or minor mismatch')
        keys=http.create_keys(lab,env)
        key=write_key(lab,env)
        sql('ALTER TABLE alerts SET (autovacuum_enabled=false, toast.autovacuum_enabled=false)')
        sql(http.unique_fixture(load.ROWS))
        sql(migration)
        sql('VACUUM ANALYZE alerts')
        result=[]
        with closing(mixed.connect(lab,'sample')) as sample,sample.cursor() as cur:
            storage=seed_storage(cur)
        with closing(mixed.connect(lab,'postgres')) as admin,admin.cursor() as ddl:
            for depth, wal_mode in ((d,w) for d in depths for w in wal_modes):
                mixed.clone(ddl,'active','sample')
                try:
                    with closing(mixed.connect(lab,'active')) as monitor,monitor.cursor() as cur:
                        effective=mixed.scalar(cur,"SELECT current_setting('default_toast_compression') || ',' || current_setting('jit')")
                        require(effective==codec+',off','Clone did not inherit controlled codec and JIT')
                        if wal_mode:
                            cur.execute('CREATE EXTENSION pg_walinspect')
                        result.append(phase(lab,env,keys,key,cur,depth,codec,wal_mode))
                finally:
                    ddl.execute('DROP DATABASE active')
    return {'major':major, 'codec':codec, 'jit':'off', 'version':version, 'seed':storage, 'phases':result}


def run(base):
    build=base/'wheel'
    build.mkdir()
    wheel,_,_=prepare(build,engines.PRODUCT,False)
    migration=(build/'projected/alerta/sql/indexed_history.sql').read_text()
    data=[]
    for repeat, order in enumerate((CELLS,list(reversed(CELLS))),1):
        for pos,(major,codec) in enumerate(order):
            depths=(1,100) if (CELLS.index((major,codec))+repeat)%2 else (100,1)
            with TemporaryDirectory(prefix='fp-codec-') as tmp:
                result=cell(Path(tmp),build,migration,major,codec,depths)
            data.append(dict(repeat=repeat,position=pos,**result))
            print(f'Qualified PG{major} {codec} both depths (order {repeat})',file=sys.stderr,flush=True)
    for depth in (1,100):
        checks={p['targets']['logical_sha256'] for r in data for p in r['phases'] if p['depth']==depth}
        require(len(checks)==1, 'Different target parent IDs or input histories')
    return {'app':engines.PRODUCT,'wheel_sha256':wheel,'harness':http.resolve_commit('HEAD'),
            'seed_sql_sha256':sha256(http.unique_fixture(load.ROWS).encode()).hexdigest(),
            'migration_sha256':sha256(migration.encode()).hexdigest(),'fixture_alerts':load.ROWS,
            'linux_ticks_per_second':os.sysconf('SC_CLK_TCK'),'targets_per_phase':TARGETS,
            'concurrent_clients':4,'sample_columns':['ack_http_ms','readback_http_ms','ack_body_bytes','readback_bytes'],
            'cells':data}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.parse_args()
    with TemporaryDirectory(prefix='fp-codec-build-') as folder:
        print(json.dumps(run(Path(folder)),separators=(',',':')))
