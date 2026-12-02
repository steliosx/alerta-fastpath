"""One-shot, private PostgreSQL probe of timer durability, monitoring and pool stages.

Run from the repository root with python -m bench.worker_metrics_trial --output result.json.
Requires local non-root PostgreSQL server binaries. No existing database is used.
"""
import argparse
import json
import logging
import math
import os
import platform
import secrets
import subprocess
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

from alerta.app import db
from alerta.database.backends.postgres.pool import timing_log
from alerta.fastpath import create_app
from alerta.models.key import ApiKey
from fastpath_tests.test_pool_postgres import DATABASE, PgLab

ROOT = Path(__file__).resolve().parents[1]


def p95(values):
    return sorted(values)[math.ceil(len(values) * .95) - 1]


class Stages(logging.Handler):
    def __init__(self):
        super().__init__()
        self.values = defaultdict(list)

    def emit(self, record):
        stage, ms = record.args
        self.values[stage].append(ms)

    def report(self):
        return {key: {'n': len(values), 'p95_ms': round(p95(values), 4),
                      'total_ms': round(sum(values), 3)} for key, values in sorted(self.values.items())}


def run_arm(lab, name, batch, snapshot, requests, clients, rows):
    # Schema names come only from the fixed arms in main().
    with closing(lab.connect('a')) as conn, conn.cursor() as cursor:
        cursor.execute(f'CREATE SCHEMA {name}')
        conn.commit()
    app = create_app({
        'DATABASE_URL': lab.uri(), 'DATABASE_NAME': DATABASE, 'DATABASE_SCHEMA': name,
        'DATABASE_RAISE_ON_ERROR': True, 'AUTH_REQUIRED': True, 'ALLOW_READONLY': False,
        'DEBUG': False, 'SECRET_KEY': secrets.token_hex(32), 'PLUGINS': [], 'AUDIT_URL': None,
        'LOG_LEVEL': 'CRITICAL', 'FASTPATH_POOL_SIZE': clients, 'FASTPATH_POOL_TIMEOUT': 4,
        'FASTPATH_TIMER_BATCH_SIZE': batch, 'FASTPATH_MONITOR_SNAPSHOT': snapshot,
        'FASTPATH_POOL_TIMING': True,
    })
    pooled = app.extensions['alerta.postgres'].pool.worker()
    with app.test_request_context('/'):
        key = ApiKey(user='operator', scopes=['admin']).create().key
    headers = {'Authorization': 'Key ' + key}

    def seed(start, count):
        with closing(lab.connect('a')) as conn, conn.cursor() as cur:
            cur.execute(f"""
                INSERT INTO {name}.alerts(id, resource, event, environment, severity, status)
                SELECT i::text, i::text, 'disk', 'Production', 'major', 'open'
                  FROM generate_series(%s, %s) AS i
            """, (start, start + count - 1))
            conn.commit()

    def persistent_count():
        return lab.query('a', f"SELECT COALESCE(sum(count),0) FROM {name}.metrics WHERE type='timer'")[0][0]

    def drain():
        for _ in range(clients):
            if not pooled.slots.acquire(timeout=4):
                raise RuntimeError('pool reset did not finish')
        for _ in range(clients):
            pooled.slots.release()

    def call(path, expected_rows):
        start = time.perf_counter()
        reply = app.test_client().get(path, headers=headers)
        if reply.status_code != 200:
            raise AssertionError((path, reply.status_code, reply.get_data()[:200]))
        if path == '/alerts/count':
            assert reply.json['total'] == expected_rows
        elif path == '/management/status':
            totals = [m['value'] for m in reply.json['metrics'] if (m['group'], m['type'], m['name']) == ('alerts', 'gauge', 'total')]
            assert totals == [expected_rows], totals
        elif path == '/management/metrics':
            assert f'alerta_alerts_total {expected_rows}' in reply.get_data(as_text=True).splitlines()
        else:
            assert reply.get_data(as_text=True) == 'OK'
        return 1000 * (time.perf_counter() - start)

    stages = Stages()
    lock = threading.Lock()
    writes = 0
    update = db.update_timer

    def traced_write(timer):
        nonlocal writes
        with lock:
            writes += 1
        return update(timer)

    def phase(paths):
        nonlocal writes
        writes = 0
        drain()
        stages.values.clear()
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=clients) as threads:
            latencies = list(threads.map(lambda path: call(path, rows), paths))
        elapsed = time.perf_counter() - started
        drain()
        return {'requests': len(paths), 'timer_upserts': writes, 'requests_per_s': round(len(paths) / elapsed, 2),
                'p95_ms': round(p95(latencies), 3), 'pool_stages': stages.report()}

    seed(1, rows)
    assert app.test_client().get('/management/metrics').status_code == 401
    call('/management/gtg', rows)
    drain()
    level, propagate, disabled = timing_log.level, timing_log.propagate, timing_log.disabled
    timing_log.disabled = False
    timing_log.propagate = False
    timing_log.setLevel(logging.INFO)
    timing_log.addHandler(stages)
    try:
        with patch.object(db, 'update_timer', new=traced_write):
            result = {'timer_batch_size': batch, 'snapshot': snapshot}
            result['count'] = phase(['/alerts/count'] * requests)
            result['durable_after_count'] = int(persistent_count())
            assert result['durable_after_count'] == requests // batch * batch
            writes = 0
            call('/management/status', rows)
            result['scrape_flushes'] = writes
            result['durable_after_scrape'] = int(persistent_count())
            assert result['durable_after_scrape'] == requests
            result['gtg'] = phase(['/management/gtg'] * requests)
            result['scrapes'] = phase([('/management/status', '/management/metrics')[i % 2] for i in range(requests)])
            seed(rows + 1, 1)
            for path in ('/management/status', '/management/metrics'):
                call(path, rows + 1)
            assert result['gtg']['pool_stages']['sql_execute']['n'] == requests
            return result
    finally:
        drain()
        pooled.executor.shutdown(wait=True)
        timing_log.removeHandler(stages)
        timing_log.setLevel(level)
        timing_log.propagate, timing_log.disabled = propagate, disabled


def main():
    if not __debug__:
        raise RuntimeError('Correctness gates require Python without -O.')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--requests', type=int, default=49, choices=range(8, 129), metavar='8..128')
    parser.add_argument('--clients', type=int, default=4, choices=range(1, 9), metavar='1..8')
    parser.add_argument('--rows', type=int, default=1000, choices=range(1, 10001), metavar='1..10000')
    parser.add_argument('--reverse', action='store_true', help='reverse measurement order')
    parser.add_argument('--contention', action='store_true', help='run fixed-budget pool and scrape-alignment trial')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.contention:
        from bench.worker_contention import run_contention
        run_contention(args)
        return
    with ExitStack() as cleanup, patch.dict(os.environ, {k: v for k, v in os.environ.items() if not k.startswith('PG')}, clear=True):
        class Resources:
            addCleanup = staticmethod(cleanup.callback)
        lab = PgLab(Resources())
        paths = ['alerta/database/backends/postgres/base.py', 'alerta/database/backends/postgres/pool.py',
                 'alerta/management/views.py', 'alerta/models/metrics.py', 'alerta/fastpath.py', 'bench/worker_metrics_trial.py']
        arms = [('immediate', 1, False), ('batched', 8, True)]
        if args.reverse:
            arms.reverse()
        result = {'git_head': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
                  'source_sha256': {p: sha256((ROOT / p).read_bytes()).hexdigest() for p in paths},
                  'python': platform.python_version(), 'postgres': lab.query('a', 'SHOW server_version')[0][0],
                  'clients': args.clients, 'rows': args.rows, 'run_order': [name for name, _, _ in arms],
                  'transport': 'Flask test client and private PostgreSQL Unix sockets', 'arms': {}}
        for name, batch, snapshot in arms:
            result['arms'][name] = run_arm(lab, name, batch, snapshot, args.requests, args.clients, args.rows)
        args.output.write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    main()
