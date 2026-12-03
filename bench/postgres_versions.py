"""Compare a single installed Fastpath wheel on isolated PostgreSQL 18.7 and 19.0 clusters."""
import argparse
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import time
from uuid import uuid4

import mixed_history_senders as mixed
import sustained_render as load
from indexed_history_product import http, prepare


PRODUCT = '4277a04969847153e88880839db7a62089ea5a07'
ORDERS = [('18','19'), ('19','18'), ('19','18'), ('18','19')]
NUMBERS = {'18': 180007, '19': 190000}
SETTINGS = """
  block_size shared_buffers work_mem maintenance_work_mem effective_cache_size max_connections
  fsync synchronous_commit full_page_writes wal_compression wal_level wal_buffers wal_segment_size
  checkpoint_timeout checkpoint_completion_target max_wal_size min_wal_size autovacuum
  random_page_cost seq_page_cost cpu_tuple_cost cpu_index_tuple_cost effective_io_concurrency
  maintenance_io_concurrency io_method io_workers io_max_concurrency io_combine_limit
  track_io_timing track_wal_io_timing jit default_statistics_target max_worker_processes
  max_parallel_workers max_parallel_workers_per_gather max_parallel_maintenance_workers
  huge_pages default_toast_compression default_transaction_isolation data_checksums
  enable_async_append enable_indexscan enable_seqscan enable_bitmapscan enable_indexonlyscan
  plan_cache_mode shared_preload_libraries max_locks_per_transaction server_encoding lc_collate
  lc_ctype TimeZone
""".lower().split()
DATABASE_STATS = """xact_commit xact_rollback blks_read blks_hit tup_returned tup_fetched tup_inserted
                    tup_updated tup_deleted temp_files temp_bytes deadlocks""".split()


def settings(cur):
    cur.execute('SELECT name, setting, unit, boot_val, source FROM pg_settings WHERE lower(name) = ANY(%s) ORDER BY name',
                (SETTINGS,))
    effective = {name: {'value':value, 'unit':unit, 'compiled_default':default, 'source':source}
                 for name,value,unit,default,source in cur.fetchall()}
    # All setting names and compiled defaults can be compared without collecting live settings
    # outside the public performance/durability allowlist above.
    cur.execute('SELECT name,boot_val,unit FROM pg_settings ORDER BY name')
    defaults = {name:[default, unit] for name,default,unit in cur.fetchall()}
    return effective, defaults


def stats(cur):
    cur.execute('SELECT pg_stat_clear_snapshot()')
    cur.execute('SELECT '+','.join(DATABASE_STATS)+' FROM pg_stat_database WHERE datname=current_database()')
    return dict(zip(DATABASE_STATS, cur.fetchone()))


def ack_gate(lab, env, keys, cur, key):
    cur.execute("SELECT id FROM alerts WHERE resource IN ('node-1','node-7') ORDER BY resource")
    target, foreign = [v[0] for v in cur.fetchall()]
    cur.execute('SELECT status,customer,cardinality(history) FROM alerts WHERE id=%s', (target,))
    state, customer, depth = cur.fetchone()
    if (state,customer)!=('open','acme'):
        raise ValueError('Synthetic scoped ACK fixture mismatch')
    cur.execute('SELECT status,customer,cardinality(history),md5(history::text) FROM alerts WHERE id=%s', (foreign,))
    foreign_before = cur.fetchone()
    if foreign_before[1]!='other':
        raise ValueError('Synthetic foreign reference mismatch')
    token = 'v2.'+str(int(time()))+'.'+str(uuid4())
    def put(port, ident, text, nonce):
        with closing(HTTPConnection('127.0.0.1', port, timeout=15)) as client:
            client.request('PUT','/operator/alerts/'+ident+'/ack',json.dumps({'action':'ack','text':text}),
                           {'Authorization':'Key '+key,'Content-Type':'application/json','Idempotency-Key':nonce})
            reply=client.getresponse()
            data=json.loads(reply.read())
            return [reply.status,data.get('actionState'),data.get('errors')]
    with load.server(lab, env, 'after', keys['admin']) as (port, _):
        first=put(port, target, 'version-trial', token)
        replay=put(port, target, 'version-trial', token)
        conflict=put(port, target, 'changed', token)
        denied=put(port, foreign, 'version-trial', 'v2.'+str(int(time()))+'.'+str(uuid4()))
        code,body,_=http.wire_request(port,'/alert/'+target,keys['acme'])
        foreign_code=http.wire_request(port,'/alert/'+foreign,keys['acme'])[0]
    row=json.loads(body).get('alert',{})
    if (first[:2]!=[200,'completed'] or replay[:2]!=[200,'completed'] or conflict[0]!=409 or
            'ack_intent_conflict' not in (conflict[2] or []) or denied[0]!=404 or foreign_code!=404
            or (code,row.get('id'),row.get('customer'),row.get('status'))!=(200,target,'acme','ack')):
        raise ValueError(f'ACK/replay/tenant failed: {first[:2]}, {replay[:2]}, {conflict[:2]}, {denied[:2]}, {foreign_code}')
    cur.execute("""SELECT status,cardinality(history),(SELECT count(*) FROM unnest(history) h
                    WHERE h.id=a.id AND h.status='ack' AND h.type='ack' AND h.text='version-trial')
                   FROM alerts a WHERE id=%s""", (target,))
    status, after_depth, matching = cur.fetchone()
    cur.execute('SELECT outcome,count(*) FROM fastpath_ack_receipts GROUP BY outcome ORDER BY outcome')
    receipts = dict(cur.fetchall())
    cur.execute('SELECT status,customer,cardinality(history),md5(history::text) FROM alerts WHERE id=%s', (foreign,))
    if status!='ack' or after_depth!=depth+1 or matching!=1 or receipts!={'completed':1} or cur.fetchone()!=foreign_before:
        raise ValueError('Committed histories/ACK receipt diverged')
    return {'first':first[:2], 'replay':replay[:2], 'changed_payload_http':conflict[0],
            'foreign_write_http':denied[0], 'foreign_read_http':foreign_code,
            'target_history_before_after':[depth,after_depth], 'matching_ack_entries':matching, 'receipts':receipts}


def setup(lab, build):
    for name in ('shipped','projected'):
        shutil.copytree(build/name, lab/name, copy_function=os.link)
    for name in ('lab_app.py','conf.py'):
        shutil.copyfile(build/name, lab/name)
    with (lab/'conf.py').open('a') as conf:
        conf.write(f'CUSTOMER_VIEWS = True\nFASTPATH_POOL_SIZE = 4\nFASTPATH_INBOUND_PROFILES = {mixed.PROFILE!r}\n'
                   'PLUGINS = []\nFASTPATH_OPERATOR_CONSOLE=True\nFASTPATH_OPERATOR_REPLAY_ACK=True\n')


def measure(lab, major, build, queries, migration):
    setup(lab, build)
    os.environ['FASTPATH_PG_BINDIR']=f'/usr/lib/postgresql/{major}/bin'
    with http.cluster(lab) as (env, sql, binary):
        live=int(sql('SHOW server_version_num'))
        if live!=NUMBERS[major]:
            raise ValueError(f'Wrong server version {live}')
        keys, controls = mixed.seed(lab, env, queries, sql, load.ROWS)
        write_key = http.command([str(Path(sys.executable).parent/'alertad'), 'key','--force','--username',
            'bench@example.invalid','--scope','write:alerts','--scope','read:alerts','--customer','acme','--duration','10800'],
            dict(env,PYTHONPATH=str(lab/'shipped')),lab)
        if not re.fullmatch(r'[A-Za-z0-9_-]{40}',write_key):
            raise ValueError('Scoped desk key unavailable')
        sql(migration)
        sql('VACUUM ANALYZE alerts')
        with closing(mixed.connect(lab, 'postgres')) as admin, admin.cursor() as ddl:
            mixed.clone(ddl, 'active','sample')
            try:
                with closing(mixed.connect(lab, 'active')) as probe, probe.cursor() as cur:
                    cur.execute('CHECKPOINT')
                    cur.execute("""SELECT customer,count(*),sum(coalesce(cardinality(history),0))
                        FROM alerts WHERE resource LIKE 'node-%' GROUP BY customer ORDER BY customer NULLS LAST""")
                    fixture=cur.fetchall()
                    effective, defaults=settings(cur)
                    cur.execute("SELECT pg_current_wal_insert_lsn()")
                    start_lsn=cur.fetchone()[0]
                    before=stats(cur)
                    data=load.phase(lab,env,'after',keys,controls,cur)
                    after=stats(cur)
                    wal=mixed.scalar(cur,'SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), %s)::bigint',(start_lsn,))
                    ack=ack_gate(lab,env,keys,cur,write_key)
            finally:
                ddl.execute('DROP DATABASE active')
    record={'server_version_num':live, 'binary':binary, 'fixture_by_customer':fixture,
            'history_oracles':controls, 'selected_settings':effective,
            'database_counter_delta':{k:after[k]-before[k] for k in before}, 'wal_bytes':wal, 'ack':ack, **data}
    return record, defaults


def run(base):
    build=base/'wheel'
    build.mkdir()
    wheel,queries,_=prepare(build,PRODUCT,False)
    migration=(build/'projected/alerta/sql/indexed_history.sql').read_text()
    phases=[]
    boot={}
    for pair, order in enumerate(ORDERS,1):
        for major in order:
            with TemporaryDirectory(prefix='fp-pg'+major+'-') as tmp:
                data, defs=measure(Path(tmp),major,build,queries,migration)
            if major in boot and boot[major]!=defs:
                raise ValueError('Server compiled defaults changed between rounds')
            boot[major]=defs
            if phases and (phases[0]['history_oracles']!=data['history_oracles'] or
                           phases[0]['fixture_by_customer']!=data['fixture_by_customer']):
                raise ValueError('Unequal fixture or HTTP data across engines')
            phases.append(dict(pair=pair,major=major,**data))
            print(f'Qualified pair {pair} PostgreSQL {major}',file=sys.stderr,flush=True)
    changed={k:[boot['18'][k],boot['19'][k]] for k in sorted(boot['18'].keys()&boot['19'].keys())
             if boot['18'][k]!=boot['19'][k]}
    cgroup=Path('/sys/fs/cgroup')
    cpu=next((line.split(':',1)[1].strip() for line in Path('/proc/cpuinfo').read_text().splitlines()
              if line.startswith('model name')),None)
    return {'application':PRODUCT, 'wheel_sha256':wheel, 'harness':http.resolve_commit('HEAD'),
            'migration_sha256':sha256(migration.encode()).hexdigest(),
            'seed_sql_sha256':sha256(http.unique_fixture(load.ROWS).encode()).hexdigest(),
            'postgresql_packages':subprocess.check_output(['dpkg-query','-W','postgresql-18','postgresql-19'],text=True).splitlines(),
            'host':{'cpu_model':cpu, 'affinity_cpus':len(os.sched_getaffinity(0)),
                    'memory_total':next(l for l in Path('/proc/meminfo').read_text().splitlines() if l.startswith('MemTotal')),
                    'cgroup':{n:(cgroup/n).read_text().strip() for n in ('cpu.max','memory.max','memory.swap.max')
                              if (cgroup/n).is_file()}},
            'common_compiled_defaults_changed':changed, 'new_setting_names':sorted(boot['19'].keys()-boot['18'].keys()),
            'removed_setting_names':sorted(boot['18'].keys()-boot['19'].keys()),
            'fixture_alerts':load.ROWS,'page_size':mixed.SIZE,'sender_depth':mixed.DEPTH,'rates':load.RATES,
            'offsets':load.OFFSETS,'duration_seconds':load.DURATION,'linux_ticks_per_second':os.sysconf('SC_CLK_TCK'),
            'requests_columns':['nominal_slot','start_ms_after_epoch','wire_ms'],'phases':phases}


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.parse_args()
    with TemporaryDirectory(prefix='fp-pg-versions-') as folder:
        result=run(Path(folder))
        print(json.dumps(result,separators=(',',':')))
        if any(lane['errors'] for r in result['phases'] for lane in r['lanes'].values()) or any(
                not state['ok'] for r in result['phases'] for state in r['durable'].values()):
            raise SystemExit('Traffic or receipt verification failed')
