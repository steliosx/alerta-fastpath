"""Compare exact Fastpath revisions for intake and event-time blackout handling in private PostgreSQL."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

from operator_shift import BASELINE, request, stable_id, worker
from pool_matrix import command, db_url, matrix

CURRENT = '2026-01-01T12:00:00.000Z'
LATE = '2001-01-01T12:00:00.000Z'
CORE = ['remote_ip', 'reject', 'heartbeat', 'blackout', 'forwarder']
# Exact operator and sender expectations. Current means inside 2025–2099.
# Receipt happens now; blackout classification uses each payload's createTime.
POLICIES = (
    ('current_global', 'GlobalPause', 'east', CURRENT, 202),
    ('current_west', 'WestPause', 'west', CURRENT, 202),
    ('current_east', 'WestPause', 'east', CURRENT, 201),
    ('current_expired', 'ExpiredPause', 'east', CURRENT, 201),
    ('late_expired', 'ExpiredPause', 'east', LATE, 202),
    ('late_before_active', 'GlobalPause', 'east', LATE, 201),
    ('window_start', 'EdgePause', 'east', '2001-01-01T00:00:00.000Z', 202),
    ('window_end', 'EdgePause', 'east', '2001-01-02T00:00:00.000Z', 201),
)


def load_rules(sql, count):
    sql('seed', f"""INSERT INTO blackouts(id, priority, environment, service, event, tags, customer, start_time, end_time)
        SELECT md5('rule-'||i)::uuid::text, 4, 'Development', ARRAY['Desk'],
          CASE WHEN i%30=0 THEN 'GlobalPause' WHEN i%30=1 THEN 'ExpiredPause' ELSE 'noise-'||i END,
          ARRAY['policy'], CASE WHEN i%30 IN (0,1) OR (i/2)%3=0 THEN NULL
                                WHEN (i/2)%3=1 THEN 'east' ELSE 'west' END,
          CASE WHEN i%2=0 THEN timestamp '2025-01-01' ELSE timestamp '2000-01-01' END,
          CASE WHEN i%2=0 THEN timestamp '2099-01-01' ELSE timestamp '2002-01-01' END
        FROM generate_series(1,{count}) i;
        INSERT INTO blackouts(id, priority, environment, service, event, tags, customer, start_time, end_time) VALUES
          ('west-only',4,'Development',ARRAY[]::text[],'WestPause',ARRAY[]::text[],'west','2025-01-01','2099-01-01'),
          ('edge',4,'Development',NULL,'EdgePause',NULL,NULL,'2001-01-01','2001-01-02');
        ANALYZE blackouts""")


def statement_counters(cur):
    cur.execute("""SELECT query,calls,rows,shared_blks_hit,shared_blks_read,total_exec_time FROM pg_stat_statements
                   WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND toplevel""")
    totals = {}
    for statement, calls, rows, hits, reads, exec_ms in cur.fetchall():
        query = ' '.join(statement.lower().split())
        if not (query.startswith(('select', 'insert', 'update', 'delete')) and
                re.search(r'\b(blackouts|alerts|keys|metrics|pg_advisory_xact_lock)\b', query)):
            continue
        if 'pg_stat_statements' in query:
            continue
        if 'from blackouts' in query:
            label = 'blackout_lookup'
        elif 'from alerts' in query and 'for update' in query:
            label = 'locked_match'
        elif 'pg_advisory_xact_lock' in query:
            label = 'first_receipt_lock'
        elif query.startswith('update alerts'):
            label = 'alert_update'
        elif query.startswith('insert into alerts'):
            label = 'alert_insert'
        elif re.search(r'\bmetrics\b', query):
            label = 'metrics'
        elif re.search(r'\bkeys\b', query):
            label = 'credentials'
        else:
            label = 'alert_read'
        bucket = totals.setdefault(label, dict(calls=0, rows=0, shared_hits=0, shared_reads=0, execution_ms=0))
        for key, value in zip(bucket, (calls, rows, hits, reads, exec_ms)):
            bucket[key] += value
    for bucket in totals.values():
        bucket['execution_ms'] = round(bucket['execution_ms'], 3)
    return totals


def trial(port, keys, conn, samples):
    expected = {}
    outcomes = {}
    def phase(name, event, customer, when, status, kind=None):
        times = []
        with conn.cursor() as cur:
            cur.execute('SELECT pg_stat_statements_reset()')
            cur.execute('SELECT pg_current_wal_insert_lsn()')
            before = cur.fetchone()[0]
            for i in range(samples):
                resource = f'policy-{name if kind is None else "flow"}-{i}'
                original = stable_id(resource + '-new')
                receipt = stable_id(resource + '-' + (kind or 'new'))
                payload = dict(id=receipt, resource=resource, event=event, severity='normal' if kind=='correlate' else 'major',
                               environment='Development', service=['Desk'], tags=['policy'], attributes={'fixture':True},
                               origin='desk-lab', value='1', createTime=when, correlate=['DeskOpen','DeskRecovery'] if kind else [])
                start = perf_counter()
                code, body = request(port, keys[customer], 'POST', '/alert', payload)
                times.append(round((perf_counter() - start)*1000, 3))
                if code != status:
                    raise RuntimeError(f'{name} returned HTTP {code}, expected {status}')
                if code == 202:
                    if body.get('id') != receipt:
                        raise RuntimeError('Unexpected blackout receipt')
                    continue
                row = body['alert']
                wanted = dict(id=original, lastReceiveId=receipt, event=event, severity=payload['severity'], customer=customer,
                              status='closed' if kind=='correlate' else 'open', duplicateCount=int(kind=='duplicate'),
                              repeat=kind=='duplicate', tags=['policy'], attributes={'fixture':True,'ip':'127.0.0.1'})
                if any(row.get(k) != v for k,v in wanted.items()):
                    mismatches = ','.join(k for k,v in wanted.items() if row.get(k)!=v)
                    raise RuntimeError(f'{name} returned unexpected {mismatches}')
                expected[resource] = (original,receipt,event,wanted['severity'],customer,wanted['status'],
                                      wanted['duplicateCount'],wanted['repeat'],wanted['tags'],wanted['attributes'],
                                      ['severity','new'] if kind=='correlate' else ['new'])
            cur.execute('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)', (before,))
            wal = int(cur.fetchone()[0])
            counters = statement_counters(cur)
            # Check persisted state after every phase, outside its time/WAL/SQL interval.
            cur.execute("""SELECT resource,id,last_receive_id,event,severity,customer,status,duplicate_count,repeat,tags,attributes,
                            ARRAY(SELECT h.type FROM unnest(history) h)
                            FROM alerts WHERE resource LIKE 'policy-%' ORDER BY resource""")
            actual = {r[0]: tuple(r[1:]) for r in cur.fetchall()}
            if actual != expected:
                keys_differ = set(actual)^set(expected)
                bad_fields = [[j for j, (a,e) in enumerate(zip(actual[k],expected[k])) if a!=e]
                              for k in actual.keys() & expected.keys() if actual[k]!=expected[k]]
                raise RuntimeError(f'{name} stored state mismatch (row-count delta {len(keys_differ)}, fields {bad_fields[:1]})')
        return dict(http_status=status, requests=samples, latency_ms=times, median_ms=median(times),
                    wal_bytes=wal, pg_stat_statements=counters, reconciled_total=len(expected))

    for kind, event in [('new','DeskOpen'),('duplicate','DeskOpen'),('correlate','DeskRecovery')]:
        outcomes[kind] = phase(kind,event,'west',CURRENT,201,kind)
    for policy in POLICIES:
        outcomes[policy[0]] = phase(*policy)
    digest = sha256(json.dumps(sorted(expected.items()), sort_keys=True).encode()).hexdigest()
    return {'phases':outcomes, 'final_verified_rows':len(expected), 'state_sha256':digest}


def run(args):
    import psycopg2
    args.rows = 1000
    def experiment(lab, env, key, cmd, sql, baseline, source):
        sql('seed', "ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
        cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
        sql('seed','CREATE EXTENSION pg_stat_statements')
        keys = {}
        for customer in ('west','east'):
            keys[customer] = command([str(Path(sys.executable).parent/'alertad'),'key','--force','--username',
                                      'bench@example.invalid', '--scope','write:alerts','--scope','read:alerts','--customer',customer,
                                      '--duration','3600'],dict(env,DATABASE_URL=db_url('seed',lab),PYTHONPATH=str(lab/'candidate')),lab)
        load_rules(sql,args.rules)
        rule_groups = sql('seed', """SELECT coalesce(customer,'global'), CASE WHEN end_time<'2020-01-01'
                             THEN 'expired' ELSE 'active' END, count(*) FROM blackouts GROUP BY 1,2 ORDER BY 1,2""").splitlines()
        results = []
        for rep in range(args.repetitions):
            for variant in (('baseline','candidate') if rep%2==0 else ('candidate','baseline')):
                cmd('createdb','-T','seed','shift')
                try:
                    sql('shift','CHECKPOINT')
                    with closing(psycopg2.connect(db_url('shift',lab),user=env['PGUSER'],password=env['PGPASSWORD'])) as conn:
                        conn.autocommit=True
                        config=f"PLUGINS={CORE!r}\nCUSTOMER_VIEWS=True\nNOTIFICATION_BLACKOUT=False\nFWD_DESTINATIONS=[]"
                        with worker(lab,env,lab/variant,key,'policy-'+variant,config) as port:
                            result=trial(port,keys,conn,args.samples)
                        results.append(dict(repetition=rep+1,variant=variant,**result))
                finally:
                    cmd('dropdb','shift')
        if len({r['state_sha256'] for r in results}) != 1:
            raise RuntimeError('Different final states across revisions or repetitions')
        return dict(baseline=baseline,source=source,postgres=cmd('postgres','--version'),core_plugins=CORE,
                    seed_alerts=args.rows,blackout_rule_groups=rule_groups,samples=args.samples,trials=results)
    with TemporaryDirectory(prefix='fp-policy-') as lab:
        print(json.dumps(matrix(Path(lab),args,experiment=experiment,baseline=BASELINE), separators=(',',':')))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.add_argument('--rules',type=int,choices=(3000,12000),default=12000)
    parser.add_argument('--samples',type=int,choices=(4,16,32),default=16)
    parser.add_argument('--repetitions',type=int,choices=(1,2,4),default=2)
    run(parser.parse_args())
