"""Separate whole-cluster physical WAL and normalized statement WAL for the mixed history benchmark."""
import argparse
from collections import defaultdict
from contextlib import closing
from itertools import product
import json
import os
from pathlib import Path
import tempfile

import mixed_history_senders as mix

MODES = ('desk_only', 'sender_only', 'mixed', 'mixed_paced')
ARMS = mix.ARMS


def statement_group(query):
    q = ' '.join(query.lower().split())
    if q.startswith('with seed as materialized'):
        return 'indexed broad history'
    if 'from alerts, unnest(history' in q and 'order by update_time desc' in q and 'where environment=' not in q:
        return 'flat broad history'
    for verb in ('update', 'insert into', 'select'):
        for table in ('alerts', 'keys', 'metrics', 'blackouts', 'customers', 'users'):
            if (q.startswith(verb+' '+table+' ') or (verb == 'select' and q.startswith('select ')
                    and (' from '+table+' ' in q or q.endswith(' from '+table)))):
                return verb+' '+table
    return 'other '+q.split(' ', 1)[0]


def inspect_wal(cur, start, end):
    cur.execute("""SELECT query, calls, wal_records, wal_fpi, wal_bytes::bigint
                     FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
                      AND wal_bytes>0""")
    statements = defaultdict(lambda:[0]*4)
    for query, *metrics in cur.fetchall():
        bucket = statements[statement_group(query)]
        for i,val in enumerate(metrics):
            bucket[i] += val
    # Flush beyond the recorded interval. The marker is outside [start,end).
    cur.execute("SELECT pg_logical_emit_message(true,'fp_wal_fixture','end')")
    cur.execute("""SELECT resource_manager,record_type,count(*),sum(record_length-fpi_length)::bigint,
                         sum(fpi_length)::bigint,sum(record_length)::bigint
                    FROM pg_get_wal_records_info(%s,%s)
                    GROUP BY 1,2 ORDER BY 6 DESC""", (start,end))
    classes = cur.fetchall()
    cur.execute("""
       WITH blocks AS (
            SELECT CASE WHEN b.reldatabase != d.oid THEN '(other database)'
                        ELSE COALESCE(c.relname, '(unmapped)') END rel,
                   b.resource_manager,b.record_type,b.block_fpi_length
              FROM pg_get_wal_block_info(%s,%s,false) b JOIN pg_database d ON d.datname=current_database()
              LEFT JOIN pg_class c ON b.reldatabase=d.oid
                AND c.oid=pg_filenode_relation(b.reltablespace, b.relfilenode)
       )
       SELECT CASE WHEN rel LIKE 'pg_toast_%%_index' THEN 'TOAST index'
                   WHEN rel LIKE 'pg_toast_%%' THEN 'TOAST heap' ELSE rel END,
              resource_manager, record_type, count(*), sum(block_fpi_length)::bigint FROM blocks
        GROUP BY 1,2,3 ORDER BY 5 DESC NULLS LAST, 4 DESC
    """, (start,end))
    return {'statement_counters':dict(statements), 'physical_wal_classes':classes, 'wal_blocks':cur.fetchall()}


def command(lab, env, name, *args):
    return mix.http.command([str(Path(os.environ['FASTPATH_PG_BINDIR']) / name), *map(str,args)], env, lab)


def run(lab, source, rows):
    wheel, queries, _ = mix.prepare(lab, source, False)
    with (lab/'conf.py').open('a') as f:
        f.write(f'CUSTOMER_VIEWS = True\nFASTPATH_POOL_SIZE=4\nFASTPATH_INBOUND_PROFILES={mix.PROFILE!r}\n')
    migration = (lab/'projected/alerta/sql/indexed_history.sql').read_text()
    phases = []
    with mix.http.cluster(lab) as (env, rawsql, version):
        rawsql("ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
        command(lab,env,'pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
        rawsql('CREATE EXTENSION pg_stat_statements; CREATE EXTENSION pg_walinspect;')
        keys, controls = mix.seed(lab,env,queries,rawsql,rows)
        config = {k:rawsql('SHOW '+k) for k in ('data_checksums','wal_log_hints','full_page_writes','wal_compression',
                    'checkpoint_timeout','max_wal_size','shared_buffers','synchronous_commit')}
        with closing(mix.connect(lab,'postgres')) as admin, admin.cursor() as ddl:
            mix.clone(ddl,'migrated','sample')
            command(lab,env,'psql','-XAtq','-v','ON_ERROR_STOP=1','-d','migrated','-f',lab/'projected/alerta/sql/indexed_history.sql')
            cases = list(product(('original','frozen_warm'),MODES,ARMS))
            # Stock smoke samples the key breakdown paths; the large run traverses each cell in both directions.
            if rows == 1000:
                orders = [[cases[0],cases[4],cases[8],cases[11],cases[-1]]]
            else:
                orders = [cases, list(reversed(cases))]
            for order, cells in enumerate(orders):
                for conditioning, mode, arm in cells:
                    mix.clone(ddl,'active','sample' if arm=='flat_unindexed' else 'migrated')
                    try:
                        with closing(mix.connect(lab,'active')) as db, db.cursor() as cur:
                            if conditioning == 'frozen_warm':
                                cur.execute('VACUUM (FREEZE, ANALYZE) alerts, keys, metrics')
                                cur.execute('SELECT sum(octet_length(array_send(history))) FROM alerts')
                                cur.fetchone()
                            cur.execute('CHECKPOINT')
                            with mix.server(lab,env,'active',arm,keys['admin']) as port:
                                record=mix.sample(port,keys,controls,cur,2 if rows==1000 else 4,
                                                  mix.ROLES[order%2],mode=mode,audit=inspect_wal)
                            if mix.scalar(cur,'SELECT count(*) FROM alerts') != rows+2:
                                raise ValueError('unexpected fixture size')
                            phases.append(dict(conditioning=conditioning,mode=mode,arm=arm,order=order,**record))
                    finally:
                        ddl.execute('DROP DATABASE active')
    return {'schema':1,'rows':rows,'postgres':version,'harness':mix.http.resolve_commit('HEAD'),'product':source,
            'wheel_sha256':wheel,'desk_page':mix.SIZE,'fixture':controls,'postgres_settings':config,
            'wal_stats_columns':['rmgr','record_type','records','record_bytes','fpi_bytes','total_bytes'],
            'wal_blocks_columns':['relation','rmgr','record_type','block_refs','fpi_bytes'],
            'statement_counter_columns':['calls','wal_records','fpi_count','wal_bytes'],
            'phases':phases}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',action='store_true',required=True)
    p.add_argument('--product',required=True)
    p.add_argument('--rows',type=int,choices=(1000,100000),required=True)
    args=p.parse_args()
    with tempfile.TemporaryDirectory(prefix='fp-wal-') as d:
        print(json.dumps(run(Path(d),mix.http.resolve_commit(args.product),args.rows),separators=(',',':')))
