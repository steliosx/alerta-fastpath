"""Change only a separate session's snapshot lifetime while the same indexed desks and receivers run."""
import argparse
from contextlib import closing, ExitStack
from itertools import product
import json
from pathlib import Path
import tempfile
from time import perf_counter, sleep

import mixed_history_senders as mix
import mixed_history_wal as wal


def holder(conn, observer, pin, duration_ms):
    with conn.cursor() as cur:
        pid = mix.scalar(cur, 'SELECT pg_backend_pid()')
    def measure(start, gate, schedule):
        rows = []
        gate.wait()
        for i in range(schedule):
            due = start + .05 + i
            sleep(max(0, due - perf_counter()))
            with conn.cursor() as c, observer.cursor() as o:
                c.execute('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
                c.execute('SELECT pg_current_snapshot()')
                c.fetchone()
                begin = perf_counter()
                if not pin:
                    c.execute('COMMIT')
                probes = []
                for fraction in (.12,.86):
                    sleep(max(0, begin + duration_ms * fraction / 1000 - perf_counter()))
                    o.execute('SELECT state, backend_xmin IS NOT NULL, age(backend_xmin) FROM pg_stat_activity WHERE pid=%s', (pid,))
                    state, present, age = o.fetchone()
                    if present != pin or state != ('idle in transaction' if pin else 'idle'):
                        raise ValueError(f'Invalid external snapshot observation: {state}, present={present}')
                    probes.append([state, present, age])
                sleep(max(0, begin + duration_ms / 1000 - perf_counter()))
                if pin:
                    c.execute('COMMIT')
                rows.append({'start_ms':round((begin-start)*1000,3),'span_ms':round((perf_counter()-begin)*1000,3),
                             'xmin_probes':probes})
        return rows
    return measure


def measure_pages(cur):
    cur.execute("""
        WITH parent AS (
            SELECT resource, split_part(trim(both '()' from ctid::text),',',1)::int AS block,
                             split_part(trim(both '()' from ctid::text),',',2)::int AS item
              FROM alerts WHERE customer='east' AND resource IN ('mixed-zabbix','mixed-generic'))
        SELECT a.resource,a.block,a.item,p.upper-p.lower,t.lp_len
          FROM parent a CROSS JOIN LATERAL page_header(get_raw_page('alerts',a.block)) p
          CROSS JOIN LATERAL heap_page_items(get_raw_page('alerts',a.block)) t
         WHERE t.lp=a.item ORDER BY a.resource
    """)
    rows = cur.fetchall()
    if len(rows) != 2 or any(r[-1] is None for r in rows):
        raise ValueError('Could not measure the two sender heap tuples')
    return rows


def audit(cur, start, end):
    facts=wal.inspect_wal(cur,start,end)
    cur.execute("""
        SELECT record_type,count(DISTINCT start_lsn),sum(COALESCE(block_fpi_length,0))::bigint
          FROM pg_get_wal_block_info(%s,%s,false)
         WHERE reldatabase=(SELECT oid FROM pg_database WHERE datname=current_database())
           AND relfilenode=pg_relation_filenode('alerts') AND resource_manager='Heap'
           AND record_type IN ('UPDATE','HOT_UPDATE','UPDATE+INIT')
         GROUP BY 1 ORDER BY 1
    """,(start,end))
    facts['alerts_update_records']=cur.fetchall()
    return facts


def prepare_layout(cur, fill):
    # CLUSTER and the temporary ordering index are identical for both repacked arms.
    # Place each hot parent inside the background data instead of at a possibly empty tail page.
    cur.execute(f'ALTER TABLE alerts SET (fillfactor={int(fill)})')
    cur.execute("""CREATE INDEX lab_snapshot_layout ON alerts ((CASE resource WHEN 'mixed-zabbix' THEN 'node-420-z'
                    WHEN 'mixed-generic' THEN 'node-750-z' ELSE resource END), id)""")
    cur.execute('CLUSTER alerts USING lab_snapshot_layout')
    cur.execute('DROP INDEX lab_snapshot_layout')
    cur.execute('VACUUM ANALYZE alerts')


def run(lab, source, rows):
    wheel, queries, _=mix.prepare(lab,source,False)
    with (lab/'conf.py').open('a') as f:
        f.write(f'CUSTOMER_VIEWS = True\nFASTPATH_POOL_SIZE=4\nFASTPATH_INBOUND_PROFILES={mix.PROFILE!r}\n')
    phases=[]
    with mix.http.cluster(lab) as (env,rawsql,version):
        rawsql("ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
        wal.command(lab,env,'pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
        rawsql('CREATE EXTENSION pg_stat_statements; CREATE EXTENSION pg_walinspect; CREATE EXTENSION pageinspect')
        keys,controls=mix.seed(lab,env,queries,rawsql,rows)
        wal.command(lab,env,'psql','-XAtq','-v','ON_ERROR_STOP=1','-d','sample','-f',lab/'projected/alerta/sql/indexed_history.sql')
        with closing(mix.connect(lab,'postgres')) as admin, admin.cursor() as ddl:
            for fill in (100,70):
                name='packed'+str(fill)
                mix.clone(ddl,name,'sample')
                with closing(mix.connect(lab,name)) as db, db.cursor() as cur:
                    prepare_layout(cur,fill)
            cases=list(product(('sample','packed100','packed70'),(40,200,800),(False,True)))
            schedules=[cases,list(reversed(cases))] if rows==100000 else [[cases[i] for i in (0,1,5,17)]]
            for rep,order in enumerate(schedules):
                for layout,duration,pin in order:
                    mix.clone(ddl,'active',layout)
                    try:
                        with ExitStack() as s:
                            db, probe, observer=[s.enter_context(closing(mix.connect(lab,'active'))) for _ in range(3)]
                            cur=s.enter_context(db.cursor())
                            cur.execute('CHECKPOINT')
                            before=measure_pages(cur)
                            port=s.enter_context(mix.server(lab,env,'active','indexed_read',keys['admin']))
                            result=mix.sample(port,keys,controls,cur,2 if rows==1000 else 4,mix.ROLES[rep%2],
                                mode='mixed_paced',audit=audit,snapshot_probe=holder(probe,observer,pin,duration))
                            after=measure_pages(cur)
                            if sum(r[1] for r in result['alerts_update_records']) != result['accepted']:
                                raise ValueError('WAL updates of sender parents disagree with authenticated receipt count')
                            if mix.scalar(cur,'SELECT count(*) FROM alerts') != rows+2:
                                raise ValueError('Wrong alert count')
                            phases.append(dict(rep=rep,layout=layout,span_ms=duration,held=pin,
                                               sender_pages_before=before,sender_pages_after=after,**result))
                    finally:
                        ddl.execute('DROP DATABASE active')
    return {'rows':rows,'product':source,'harness':mix.http.resolve_commit('HEAD'),'postgres':version,'wheel_sha256':wheel,
            'page_columns':['resource','block','line_pointer','free_bytes','tuple_bytes'],
            'alert_record_columns':['wal_type','distinct_records','fpi_bytes'],'controls':controls,'phases':phases}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',action='store_true',required=True)
    p.add_argument('--product',required=True)
    p.add_argument('--rows',type=int,choices=(1000,100000),required=True)
    args=p.parse_args()
    with tempfile.TemporaryDirectory(prefix='fp-xmin-') as d:
        print(json.dumps(run(Path(d),mix.http.resolve_commit(args.product),args.rows),separators=(',',':')))
