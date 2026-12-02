"""Measure disposable PostgreSQL key accounting and bounded bulk dispatch/hydration."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import Mock, patch


def sample(fn):
    start = perf_counter()
    value = fn()
    return value, round((perf_counter() - start) * 1000, 3)


def worker(source, enabled, samples):
    import psycopg2
    sys.path.insert(0, str(source))
    import alerta
    from alerta.app import db
    from alerta.fastpath import create_app
    from alerta.models.key import ApiKey

    if Path(alerta.__file__).resolve().parent != source / 'alerta':
        raise RuntimeError('Unexpected application import')
    app = create_app({'FASTPATH_POOL_SIZE': 8, 'CUSTOMER_VIEWS': True,
                      'FASTPATH_ATOMIC_KEY_USAGE': enabled, 'FASTPATH_BULK_ID_BATCHES': enabled})
    results = {}
    for clients in (1, 8):
        for shared in (True, False):
            with app.app_context():
                keys = [ApiKey(user='bench', customer='west', scopes=['read:alerts']).create()
                        for _ in range(1 if shared else clients)]
            def check(i):
                key = keys[i % len(keys)]
                with app.test_request_context('/'):
                    value = ApiKey.verify_key(key.key)
                    if not value or value.id != key.id or value.customer != 'west' or value.scopes != ['read:alerts']:
                        raise RuntimeError('Credential readback failed')
            with ThreadPoolExecutor(clients) as ex:
                list(ex.map(check, range(clients)))
                start = perf_counter()
                times = list(ex.map(lambda i: sample(lambda: check(i))[1], range(samples)))
                duration = perf_counter() - start
            with app.app_context():
                counts = [db.get_key(key.key).count for key in keys]
                if shared:
                    expected = [samples + clients]
                else:
                    expected = [1 + len(range(n, samples, clients)) for n in range(clients)]
                if counts != expected:
                    raise RuntimeError('Credential usage count mismatch')
            results[f'key_{clients}_{"shared" if shared else "individual"}'] = {
                'completed': samples, 'operations_per_second': samples / duration, 'latency_ms': times,
                'median_ms': median(times), 'accounted_including_warmup': counts}

    # Hold authentication at the common baseline while measuring bulk dispatch.
    app.config['FASTPATH_ATOMIC_KEY_USAGE'] = False
    with app.app_context():
        key = ApiKey(user='writer', customer='west', scopes=['read:alerts', 'write:alerts']).create()
    headers = {'Authorization': 'Key ' + key.key}
    client = app.test_client()
    with closing(psycopg2.connect(os.environ['DATABASE_URL'])) as audit, audit.cursor() as cur:
        def ids(event, count):
            cur.execute("SELECT id FROM alerts WHERE customer='west' AND event=%s ORDER BY resource LIMIT %s", (event, count))
            return [r[0] for r in cur.fetchall()]
        bulk_ids = ids('BulkAction', 1000)
        status_ids = ids('BulkStatus', 1000)
        if (len(bulk_ids), len(status_ids)) != (1000, 130):
            raise RuntimeError('Invalid bulk fixture')
        delay = Mock(return_value=SimpleNamespace(id='fixture-task'))
        # Capture the message at the Celery dispatch boundary, without a real broker.
        fake_tasks = SimpleNamespace(action_alerts=SimpleNamespace(delay=delay))
        with patch.dict('sys.modules', {'alerta.tasks': fake_tasks}):
            def bulk_action():
                response = client.put('/_bulk/alerts/action?event=BulkAction&sort-by=resource',
                                      headers=headers, json={'action': 'ack'})
                if (response.status_code != 202 or delay.call_args.args[0] != bulk_ids or
                        delay.call_args.args[-1] != ['west']):
                    raise RuntimeError('Bulk action membership, order or customer mismatch')
                delay.reset_mock()
            bulk_action()
            times = [sample(bulk_action)[1] for _ in range(4)]
            results['queue_bulk_action'] = {'alerts': len(bulk_ids), 'latency_ms': times, 'median_ms': median(times)}

        def bulk_status():
            response = client.put('/_bulk/alerts/status?event=BulkStatus&sort-by=resource',
                                  headers=headers, json={'status': 'ack'})
            if response.status_code != 200 or response.get_json()['updated'] != status_ids:
                raise RuntimeError('Bulk status membership or order mismatch')
        times = []
        for _ in range(3):
            cur.execute("UPDATE alerts SET status='open', history='{}' WHERE event='BulkStatus'")
            audit.commit()
            times.append(sample(bulk_status)[1])
            cur.execute("SELECT count(*) FILTER (WHERE customer='west' AND status='ack'), "
                        "count(*) FILTER (WHERE customer='east' AND status='open') FROM alerts WHERE event='BulkStatus'")
            if cur.fetchone() != (130, 130):
                raise RuntimeError('Bulk status mutation did not reconcile by customer')
        results['bulk_status'] = {'alerts': len(status_ids), 'latency_ms': times, 'median_ms': median(times)}
    return results


def run(args):
    from pool_matrix import matrix, db_url
    args.rows = 2500
    def experiment(lab, env, key, cmd, sql, baseline, source):
        sql('seed', """UPDATE alerts SET customer = CASE WHEN substring(resource from 6)::int % 2 = 0
                              THEN 'west' ELSE 'east' END,
                         event=CASE WHEN substring(resource from 6)::int <= 260 THEN 'BulkStatus' ELSE 'BulkAction' END""")
        sql('seed', 'VACUUM ANALYZE alerts')
        results = []
        for rep in range(args.repetitions):
            for enabled in ((False, True) if rep % 2 == 0 else (True, False)):
                dbname = 'operator_auth_bulk'
                cmd('createdb', '-T', 'seed', dbname)
                try:
                    result = subprocess.run([sys.executable, '-I', '-B', str(Path(__file__).resolve()), '--worker',
                                             str(lab / 'candidate'), str(int(enabled)), str(args.samples)],
                                            cwd=lab, env=dict(env, DATABASE_URL=db_url(dbname, lab)),
                                            text=True, stdout=subprocess.PIPE, check=True)
                    results.append({'repetition': rep + 1, 'enabled': enabled, 'results': json.loads(result.stdout)})
                finally:
                    cmd('dropdb', dbname)
        return {'source': source, 'postgres': cmd('postgres', '--version'), 'rows': args.rows,
                'samples_per_key_shape': args.samples, 'bulk_atomic_key_usage': False, 'trials': results}
    with TemporaryDirectory(prefix='fp-bulk-key-') as lab:
        print(json.dumps(matrix(Path(lab), args, experiment=experiment), separators=(',', ':')))


if __name__ == '__main__':
    if len(sys.argv) == 5 and sys.argv[1] == '--worker':
        print(json.dumps(worker(Path(sys.argv[2]).resolve(), bool(int(sys.argv[3])), int(sys.argv[4]))))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument('--disposable-local', action='store_true', required=True)
        parser.add_argument('--samples', type=int, choices=(32, 64, 128, 256), default=128)
        parser.add_argument('--repetitions', type=int, choices=(1, 2, 4), default=2)
        run(parser.parse_args())
