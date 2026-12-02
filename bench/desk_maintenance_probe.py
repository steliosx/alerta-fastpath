"""Observe foreground SQL during confined housekeeping, VACUUM, checkpoint and backup.

Run from the repo root as a non-root account with local PostgreSQL server tools:
python -m bench.desk_maintenance_probe --output desk-maintenance.json
"""
import argparse
import json
import math
import platform
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
from pathlib import Path

from fastpath_tests.test_pool_postgres import PgLab, PORT, USER


SCHEMA = """
    CREATE SCHEMA desk_maintenance;
    CREATE TABLE desk_maintenance.alerts (
        tenant text NOT NULL, id integer NOT NULL, status text NOT NULL,
        last_receive integer NOT NULL, updates integer NOT NULL DEFAULT 0,
        payload text NOT NULL, PRIMARY KEY (tenant,id)
    ) WITH (autovacuum_enabled=false);
    CREATE INDEX due ON desk_maintenance.alerts(tenant,last_receive,id) WHERE status IN ('closed','expired');
    CREATE INDEX open_queue ON desk_maintenance.alerts(tenant,last_receive DESC,id) WHERE status='open';
"""
TABLE = 'desk_maintenance.alerts'
DUE = "tenant='east' AND status IN ('closed','expired') AND last_receive<1000"


def distribution(values):
    if not values:
        return {'n': 0, 'p50_ms': None, 'p95_ms': None}
    values = sorted(values)
    return {'n': len(values), 'p50_ms': round(values[math.ceil(len(values) * .50) - 1], 3),
            'p95_ms': round(values[math.ceil(len(values) * .95) - 1], 3)}


def reset_data(lab, rows):
    with closing(lab.connect('a')) as conn, conn.cursor() as cur:
        cur.execute(f'TRUNCATE {TABLE}')
        cur.execute(f"""
            INSERT INTO {TABLE} (tenant,id,status,last_receive,payload)
            SELECT tenant,i,
                   CASE WHEN i<=%s/4 THEN CASE WHEN i%%2=0 THEN 'closed' ELSE 'expired' END
                        WHEN i<=%s/2 THEN 'open' WHEN i<=3*%s/4 THEN 'closed' ELSE 'open' END,
                   CASE WHEN i<=%s/2 THEN 1 ELSE 1000+i END,
                   repeat(md5(i::text),4)
            FROM unnest(ARRAY['east','west']) AS tenant CROSS JOIN generate_series(1,%s) AS i
        """, (rows, rows, rows, rows, rows))
        conn.commit()
        for generation in range(2):
            cur.execute(f'UPDATE {TABLE} SET payload=repeat(md5(id::text || %s), 5)', (str(generation),))
            conn.commit()
        cur.execute(f'ANALYZE {TABLE}')
        conn.commit()
    lab.wait_replay('a', 'b')


def stats(lab):
    values = lab.query('a', """
        SELECT n_live_tup,n_dead_tup,pg_relation_size(relid),pg_indexes_size(relid)
        FROM pg_stat_user_tables WHERE schemaname='desk_maintenance' AND relname='alerts'
    """)[0]
    return dict(zip(('est_live', 'est_dead', 'heap_bytes', 'indexes_bytes'), values))


def housekeeping(lab, batch, rows):
    operations = []
    with closing(lab.connect('a')) as conn, conn.cursor() as cur:
        while len(operations) <= rows // batch + 1:
            cur.execute(f"""
                WITH due AS (
                    SELECT tenant,id FROM {TABLE} WHERE {DUE}
                    ORDER BY last_receive,id LIMIT %s FOR UPDATE SKIP LOCKED
                )
                DELETE FROM {TABLE} a USING due WHERE (a.tenant,a.id)=(due.tenant,due.id)
            """, (batch,))
            removed = cur.rowcount
            conn.commit()
            if not removed:
                break
            operations.append(removed)
        assert sum(operations) == rows // 4 and max(operations) <= batch
    return {'deletes_per_commit': operations, 'removed': sum(operations)}


def maintenance(lab, stage, rows):
    if stage.startswith('housekeeping_'):
        return housekeeping(lab, int(stage.split('_')[1]), rows)
    if stage == 'control':
        time.sleep(.15)
        return {'maintenance': 'none'}
    if stage in ('vacuum', 'checkpoint'):
        with closing(lab.connect('a')) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(f'VACUUM (ANALYZE) {TABLE}' if stage == 'vacuum' else 'CHECKPOINT')
        return {}
    target = lab.root / 'observed-backup'
    lab.run('pg_basebackup', '-h', lab.sockets['a'], '-p', PORT, '-U', USER, '-D', target,
            '--checkpoint=fast', '--wal-method=stream', '--no-password')
    return {'backup_bytes': sum(p.stat().st_size for p in target.rglob('*') if p.is_file())}


def observe(lab, stage, rows, clients, min_requests):
    reset_data(lab, rows)
    before = stats(lab)
    finished = threading.Event()
    first_active = threading.Barrier(clients + 2)
    records = [[] for _ in range(clients)]
    samples = []

    def interact(client):
        # All writes target separate known-open alerts, mimicking repeated desk
        # updates while other operators read the latest open records.
        with closing(lab.connect('a')) as conn, conn.cursor() as cur:
            first_active.wait(timeout=8)
            for i in range(20000):
                start = time.monotonic()
                if i % 4 == 0:
                    cur.execute(f"""
                        UPDATE {TABLE} SET updates=updates+1
                        WHERE tenant='east' AND id=%s AND status='open' RETURNING id
                    """, (rows-client,))
                    assert cur.fetchone() == (rows-client,)
                else:
                    cur.execute(f"""
                        SELECT id FROM {TABLE} WHERE tenant='east' AND status='open'
                        ORDER BY last_receive DESC,id LIMIT 15
                    """)
                    assert [r[0] for r in cur.fetchall()] == list(range(rows, rows-15, -1))
                conn.commit()
                records[client].append((start, time.monotonic(), i % 4 == 0))
                if finished.is_set() and i + 1 >= min_requests:
                    return
            raise RuntimeError('foreground request budget exhausted')

    def replay():
        with closing(lab.connect('a')) as primary, closing(lab.connect('b')) as standby:
            primary.autocommit = standby.autocommit = True
            with primary.cursor() as p, standby.cursor() as s:
                first_active.wait(timeout=8)
                while True:
                    p.execute('SELECT pg_current_wal_flush_lsn()')
                    flushed = p.fetchone()[0]
                    s.execute('SELECT greatest(pg_wal_lsn_diff(%s,pg_last_wal_replay_lsn()),0)::bigint', (flushed,))
                    samples.append(s.fetchone()[0])
                    if finished.wait(.015):
                        return

    with ThreadPoolExecutor(max_workers=clients + 1) as threads:
        workers = [threads.submit(interact, n) for n in range(clients)]
        sampler = threads.submit(replay)
        first_active.wait(timeout=8)
        start = time.monotonic()
        try:
            details = maintenance(lab, stage, rows)
        finally:
            end = time.monotonic()
            finished.set()
        for task in [*workers, sampler]:
            task.result(timeout=10)
    all_samples = [item for rec in records for item in rec]
    overlap = [1000*(b-a) for a,b,_ in all_samples if a <= end and b >= start]
    assert overlap and samples
    writes = sum(is_write for _, _, is_write in all_samples)
    expect_removed = rows // 4 if stage.startswith('housekeeping_') else 0
    expected = [('east', rows-expect_removed, writes, rows//4-expect_removed), ('west', rows, 0, rows//4)]
    check = f"""
        SELECT tenant, count(*),sum(updates),
               count(*) FILTER (WHERE status IN ('closed','expired') AND last_receive<1000)
        FROM {TABLE} GROUP BY tenant ORDER BY tenant
    """
    assert lab.query('a', check) == expected
    if expect_removed:
        assert lab.query('a', f"SELECT array_agg(id ORDER BY id) FROM {TABLE} WHERE tenant='east'")[0][0] == list(range(rows//4 + 1, rows + 1))
    replay_start = time.monotonic()
    lab.wait_replay('a', 'b')
    catchup = time.monotonic() - replay_start
    assert lab.query('b', check) == expected
    if stage == 'backup':
        lab.run('pg_verifybackup', lab.root / 'observed-backup')
        details['pg_verifybackup'] = 'passed'
    return {'maintenance_seconds': round(end-start, 4), 'all_foreground': distribution([1000*(b-a) for a,b,_ in all_samples]),
            'overlapping_foreground': distribution(overlap), 'committed_desk_writes': writes,
            'primary_and_replica_verified': True, 'replay_samples': len(samples), 'max_observed_replay_gap_bytes': max(samples),
            'post_phase_catchup_check_ms': round(1000*catchup, 3), 'before': before, 'after': stats(lab), **details}


def storage_experiment(lab, rows):
    # Accelerate the private launcher's inspection interval, keeping a real
    # autovacuum worker and actual cost/accounting on all four tables.
    with closing(lab.connect('a')) as admin:
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute("ALTER SYSTEM SET autovacuum_naptime TO '1s'")
            cur.execute("SELECT pg_reload_conf()")
    arms = {}
    tables = []
    with closing(lab.connect('a')) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            for fillfactor in (100, 75):
                for policy, threshold, scale in (('standard', 50, .2), ('aggressive', 10, .02)):
                    name = f'churn_{fillfactor}_{policy}'
                    tables.append(name)
                    cur.execute(f"""
                        CREATE TABLE desk_maintenance.{name} (
                            id integer PRIMARY KEY, seq integer NOT NULL, payload text NOT NULL
                        ) WITH (fillfactor={fillfactor}, autovacuum_vacuum_threshold={threshold},
                                autovacuum_vacuum_scale_factor={scale})
                    """)
                    cur.execute(f"""
                        INSERT INTO desk_maintenance.{name} SELECT i,0,repeat(md5(i::text),5)
                          FROM generate_series(1,%s) AS i
                    """, (rows,))
                    cur.execute(f'VACUUM (ANALYZE) desk_maintenance.{name}')
                    arms[name] = {'fillfactor': fillfactor, 'vacuum_threshold': threshold,
                                  'vacuum_scale_factor': scale, 'batch_ms': [], 'est_dead_by_round': [],
                                  'reads_ms': [], 'scheduled_updates': 0}
            start = time.monotonic()
            for epoch in range(12):
                # Rotate table order and update a different 5% stripe per epoch.
                for name in tables[epoch % 4:] + tables[:epoch % 4]:
                    arm = arms[name]
                    t = time.perf_counter()
                    cur.execute(f"""
                        UPDATE desk_maintenance.{name} SET seq=seq+1, payload=repeat(md5(id::text || %s),5)
                        WHERE id %% 20=%s
                    """, (str(epoch), epoch))
                    arm['scheduled_updates'] += cur.rowcount
                    arm['batch_ms'].append(1000*(time.perf_counter()-t))
                    t = time.perf_counter()
                    cur.execute(f"SELECT id FROM desk_maintenance.{name} ORDER BY id DESC LIMIT 15")
                    assert [r[0] for r in cur.fetchall()] == list(range(rows, rows-15, -1))
                    arm['reads_ms'].append(1000*(time.perf_counter()-t))
                cur.execute('SELECT pg_stat_force_next_flush()')
                for name in tables:
                    cur.execute("SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname=%s", (name,))
                    arms[name]['est_dead_by_round'].append(cur.fetchone()[0])
                time.sleep(1)
            elapsed = time.monotonic() - start
            for name in tables:
                arm = arms[name]
                cur.execute(f"SELECT count(*),sum(seq) FROM desk_maintenance.{name}")
                assert cur.fetchone() == (rows, arm['scheduled_updates'])
                cur.execute("""
                    SELECT n_tup_upd,n_tup_hot_upd,n_dead_tup,autovacuum_count,
                           pg_relation_size(relid),pg_indexes_size(relid)
                      FROM pg_stat_user_tables WHERE relname=%s
                """, (name,))
                arm.update(zip(('updates','hot_updates','est_dead','autovacuums','heap_bytes','index_bytes'), cur.fetchone()))
                assert arm['updates'] == arm['scheduled_updates']
                arm['batch'] = distribution(arm.pop('batch_ms'))
                arm['read_after_batch'] = distribution(arm.pop('reads_ms'))
    return {'elapsed_seconds': round(elapsed, 3), 'autovacuum_naptime': '1s', 'rounds': 12,
            'stripe_modulus': 20, 'pause_after_each_round_seconds': 1, 'arms': arms}


def main():
    if not __debug__:
        raise RuntimeError('Correctness gates require Python without -O.')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rows', type=int, choices=(1024, 2048, 4096, 8192), default=4096, help='rows per tenant')
    parser.add_argument('--clients', type=int, choices=range(1, 5), default=2)
    parser.add_argument('--min-requests', type=int, choices=range(16, 257), metavar='16..256', default=64)
    parser.add_argument('--reverse', action='store_true')
    parser.add_argument('--storage', action='store_true', help='run only the fillfactor/autovacuum factorial trial')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    source = Path(__file__).resolve()
    with ExitStack() as cleanup:
        class Resources:
            addCleanup = staticmethod(cleanup.callback)
        lab = PgLab(Resources())
        with closing(lab.connect('a')) as conn, conn.cursor() as cur:
            cur.execute(SCHEMA)
            conn.commit()
        if not args.storage:
            lab.standby('a', 'b')
        batches = [32, 256, args.rows//4]
        order = ['control'] + [f'housekeeping_{b}' for b in batches] + ['vacuum', 'checkpoint', 'backup']
        if args.reverse:
            order.reverse()
        result = {'git_head': subprocess.check_output(['git','rev-parse','HEAD'], cwd=source.parents[1], text=True).strip(),
                  'source_sha256': sha256(source.read_bytes()).hexdigest(), 'python': platform.python_version(),
                  'postgres': lab.query('a','SHOW server_version')[0][0], 'rows_per_tenant': args.rows,
                  'clients': args.clients, 'minimum_requests_per_client': args.min_requests, 'order': order, 'arms': {}}
        if args.storage:
            result.pop('order')
            result.pop('clients')
            result.pop('minimum_requests_per_client')
            result.pop('arms')
            result['rows_per_table'] = result.pop('rows_per_tenant')
            result['storage'] = storage_experiment(lab, args.rows)
        for stage in [] if args.storage else dict.fromkeys(order):
            result['arms'][stage] = observe(lab, stage, args.rows, args.clients, args.min_requests)
        args.output.write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    main()
