"""PG16 physical, connection and worker metrics for the bounded stock/Fastpath comparison."""
from contextlib import closing
from time import monotonic

import psycopg2

from duplicates import worker_resources
from run import db_url, ensure


def sample_resources(lab, env, stop, pids, start):
    import os
    rows = []
    with closing(psycopg2.connect(db_url('sample',lab), user=env['PGUSER'], password=env['PGPASSWORD'],
                                  application_name='sustained-desk-observer')) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            while True:
                cur.execute("""
                    SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint AS wal_lsn_bytes,
                           x.sessions, active.client, active.running, active.parallel, active.vacuum,
                           bg.checkpoints_timed, bg.checkpoints_req, bg.buffers_checkpoint, bg.checkpoint_write_time,
                           stats.autovacuum_count, stats.autoanalyze_count, stats.n_dead_tup,
                           stats.n_tup_upd, stats.n_tup_hot_upd
                      FROM pg_stat_database x, pg_stat_bgwriter bg, pg_stat_user_tables stats,
                           (SELECT count(*) FILTER (WHERE backend_type='client backend') AS client,
                                   count(*) FILTER (WHERE backend_type='client backend' AND state='active') AS running,
                                   count(*) FILTER (WHERE backend_type='parallel worker' AND state='active') AS parallel,
                                   count(*) FILTER (WHERE backend_type='autovacuum worker') AS vacuum
                              FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()) active
                     WHERE x.datname=current_database() AND stats.relid='alerts'::regclass
                """)
                columns = [v.name for v in cur.description]
                data = dict(zip(columns,cur.fetchone()))
                resources = worker_resources(pids)
                data['worker_pss_kib'] = sum(r[1] for r in resources.values())
                data['worker_cpu_seconds'] = round(sum(r[0] for r in resources.values())/os.sysconf('SC_CLK_TCK'),3)
                data['seconds'] = round(monotonic()-start,3)
                rows.append(data)
                if stop.is_set():
                    break
                stop.wait(5)
    ensure(0 < max(r['client'] for r in rows) <= 8,'Application connection budget exceeded')
    return rows


def count_signatures(sql):
    import json
    return json.loads(sql('sample', """
        SELECT COALESCE(json_agg(r),'[]') FROM (
            SELECT CASE WHEN query ~* '^SELECT severity, status, GROUPING' THEN
                             CASE WHEN strpos(query,'SUM(n)')>0 THEN 'paired' ELSE 'marginal' END
                        WHEN query ~* '^SELECT severity, COUNT' THEN 'stock_severity'
                        WHEN query ~* '^SELECT status, COUNT' THEN 'stock_status' END AS signature,
                   sum(calls)::bigint AS calls, round(sum(total_exec_time)::numeric,2) AS exec_ms
              FROM pg_stat_statements
             WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
               AND (query ~* '^SELECT severity, status, GROUPING' OR query ~* '^SELECT (severity|status), COUNT')
             GROUP BY 1 ORDER BY 1
        ) r
    """))


def verify_signatures(rows, arm, results):
    wanted = ['stock_severity','stock_status'] if arm=='stock_pgb' else ['paired']
    calls = sum(results[k][0]['completed'] for k in ('east_queue','west_queue'))
    ensure(calls>0 and {r['signature']:r['calls'] for r in rows}=={k:calls for k in wanted},
           'SQL distribution calls differ from the number of completed full list requests')
