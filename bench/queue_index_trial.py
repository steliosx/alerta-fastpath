"""Measure operator queue pages and pasted IDs on a private PostgreSQL copy."""

import argparse
from hashlib import md5
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import UUID

ROOT = Path(__file__).resolve().parents[1]
PAGE_SIZE = 10
DB = 'operator_queue_trial'


def expected_id(prefix, i):
    return str(UUID(md5(f'{prefix}{i}'.encode(), usedforsecurity=False).hexdigest()))


def query_trial(source, rows, samples):
    # The parent starts this module in a fresh interpreter with a pinned Git export.
    sys.path.insert(0, str(source))
    import alerta
    from alerta.app import db
    from alerta.fastpath import create_app
    from alerta.models.key import ApiKey

    if Path(alerta.__file__).resolve().parent != source / 'alerta':
        raise RuntimeError('Queue trial imported the wrong application')
    app = create_app({'FASTPATH_POOL_SIZE': 2, 'CUSTOMER_VIEWS': True})
    with app.app_context():
        key = ApiKey(user='desk', customer='west', scopes=['read:alerts']).create().key
    client = app.test_client()
    headers = {'Authorization': f'Key {key}'}

    def get(path, params):
        response = client.get(path, headers=headers, query_string=params)
        if response.status_code != 200:
            raise RuntimeError(f'{path} returned HTTP {response.status_code}')
        return response

    queue = '/alerts/queue'
    base = {'status': 'open', 'page-size': PAGE_SIZE}
    active = list(range(rows - rows % 10, 0, -10))
    ids = [expected_id('pool-', i) for i in active]
    depth = min(20, len(ids) // PAGE_SIZE)
    cursor = None
    for pos in range(depth - 1):
        params = dict(base, cursor=cursor) if cursor else base
        page = get(queue, params).get_json()
        if [r['id'] for r in page['alerts']] != ids[PAGE_SIZE * pos:PAGE_SIZE * (pos + 1)]:
            raise RuntimeError('Queue cursor skipped rows while positioning')
        cursor = page['nextCursor']
    deep_ids = ids[PAGE_SIZE * (depth - 1):PAGE_SIZE * depth]
    receipt = expected_id('queue-receipt-', active[len(active) // 2])
    receipt_row = ids[len(active) // 2]
    cases = {
        'legacy_first_with_counts': ('/alerts', dict(base, **{'sort-by': 'lastReceiveTime'}), ids[:PAGE_SIZE]),
        'queue_first': (queue, base, ids[:PAGE_SIZE]),
        'legacy_deep_with_counts': ('/alerts', dict(base, page=depth, **{'sort-by': 'lastReceiveTime'}), deep_ids),
        'queue_deep': (queue, dict(base, cursor=cursor), deep_ids),
        'legacy_receipt': ('/alert/' + receipt, {}, [receipt_row]),
        'queue_receipt': (queue, {'receipt-id': receipt}, [receipt_row]),
        'legacy_prefix': ('/alert/' + receipt[:12], {}, [receipt_row]),
        'queue_prefix': (queue, {'id-prefix': receipt[:12].upper()}, [receipt_row]),
    }

    def check(response, wanted):
        data = response.get_json()
        records = data['alerts'] if 'alerts' in data else [data['alert']]
        if [r['id'] for r in records] != wanted or any(r['customer'] != 'west' for r in records):
            raise RuntimeError('Incorrect ordered result or customer scope')
        return len(response.data)

    times = {name: [] for name in cases}
    sizes = {name: [] for name in cases}
    for repeat in range(samples + 1):
        names = list(cases)
        start_at = repeat % len(names)
        for name in names[start_at:] + names[:start_at]:
            path, params, wanted = cases[name]
            start = perf_counter()
            response = get(path, params)
            elapsed = (perf_counter() - start) * 1000
            byte_count = check(response, wanted)
            if repeat:
                times[name].append(round(elapsed, 3))
                sizes[name].append(byte_count)

    # Capture the actual page statement and its plan separately from the timed samples.
    from unittest.mock import patch
    original = db._select_rows
    plans = {}

    def capture(statement, variables, fetch_size=None):
        if '_queue_limit' in variables:
            with db.get_db().cursor() as cur:
                cur.execute('EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ' + statement, variables)
                plans[name] = cur.fetchone()[0][0]
        return original(statement, variables, fetch_size)

    with patch.object(db, '_select_rows', side_effect=capture):
        for name in ('queue_first', 'queue_deep', 'queue_receipt', 'queue_prefix'):
            path, params, wanted = cases[name]
            check(get(path, params), wanted)

    return {
        'active_tenant_alerts': len(ids), 'deep_page': depth,
        'latency_ms': times, 'median_ms': {k: median(v) for k, v in times.items()},
        'median_response_bytes': {k: median(v) for k, v in sizes.items()},
        'queue_sql_plans': plans,
    }


def run(args):
    from pool_matrix import matrix, db_url
    index_sql = {
        'active': ["CREATE INDEX desk_active ON alerts (customer, last_receive_time DESC, id DESC) WHERE status='open'"],
        'paste': ["CREATE INDEX desk_receipt ON alerts (last_receive_id)",
                  "CREATE INDEX desk_prefix_id ON alerts (lower(id) text_pattern_ops)",
                  "CREATE INDEX desk_prefix_receipt ON alerts (lower(last_receive_id) text_pattern_ops)"],
    }

    def experiment(lab, env, key, cmd, sql, baseline, source):
        sql('seed', """UPDATE alerts SET
            customer = CASE WHEN substring(resource from 6)::int % 2 = 0 THEN 'west' ELSE 'east' END,
            status = CASE WHEN substring(resource from 6)::int % 5 = 0 THEN 'open' ELSE 'closed' END,
            last_receive_id = md5('queue-receipt-' || substring(resource from 6))::uuid::text""")
        sql('seed', 'VACUUM ANALYZE alerts')
        results = {}
        for name, additions in [('seed', []), ('active', index_sql['active']), ('paste', index_sql['paste']),
                                ('both', index_sql['active'] + index_sql['paste'])]:
            cmd('createdb', '-T', 'seed', DB)
            try:
                for ddl in additions:
                    sql(DB, ddl)
                child_env = dict(env, DATABASE_URL=db_url(DB, lab))
                result = subprocess.run([sys.executable, '-I', '-B', str(Path(__file__).resolve()), '--worker',
                                         str(lab / 'candidate'), str(args.rows), str(args.samples)],
                                        env=child_env, cwd=lab, text=True, check=True, stdout=subprocess.PIPE)
                result = json.loads(result.stdout)
                result['indexes_bytes'] = json.loads(sql(DB, """
                    SELECT coalesce(jsonb_object_agg(indexrelid::regclass::text,pg_relation_size(indexrelid)), '{}')
                    FROM pg_index WHERE indrelid='alerts'::regclass AND indexrelid::regclass::text LIKE 'desk_%'"""))
                sql(DB, 'CHECKPOINT')
                sql_ids = ','.join(f"'{expected_id('pool-', i * args.rows // 256)}'" for i in range(1, 257))
                write = f"""UPDATE alerts SET duplicate_count=duplicate_count+1,
                               last_receive_time=last_receive_time+interval '1 second',
                               last_receive_id=md5('new-receipt-' || id)::uuid::text
                             WHERE id IN ({sql_ids})"""
                result['write_plan'] = json.loads(sql(DB, 'EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF, FORMAT JSON) ' + write))[0]
                if sql(DB, f'SELECT sum(duplicate_count), count(*) FILTER (WHERE duplicate_count=1) FROM alerts WHERE id IN ({sql_ids})') != '256|256':
                    raise RuntimeError('Failed to reconcile update proxy')
                results[name] = result
            finally:
                cmd('dropdb', DB)
        return {'source': source, 'rows': args.rows, 'postgres': cmd('postgres', '--version'),
                'samples': args.samples, 'arms': results}

    with TemporaryDirectory(prefix='fp-queue-') as lab:
        print(json.dumps(matrix(Path(lab), args, experiment=experiment), separators=(',', ':')))


if __name__ == '__main__':
    if len(sys.argv) == 5 and sys.argv[1] == '--worker':
        print(json.dumps(query_trial(Path(sys.argv[2]).resolve(), int(sys.argv[3]), int(sys.argv[4]))))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument('--disposable-local', action='store_true', required=True)
        parser.add_argument('--rows', type=int, choices=(1000, 100000), default=100000)
        parser.add_argument('--samples', type=int, choices=(4, 8, 16, 32), default=16)
        run(parser.parse_args())
