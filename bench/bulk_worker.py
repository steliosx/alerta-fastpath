"""Exercise authenticated bulk actions on a disposable PostgreSQL broker, worker and API."""

import argparse
from contextlib import contextmanager
from importlib.metadata import version
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from bulk_worker_probe import LOGIN, prepare_fixture, run_case
from bulk_worker_revoke import prepare_revoke_fixture, queue_then_revoke, verify_after_restart
from operator_browser import lab_api
from operator_shift import request
from pool_matrix import command, daemon, db_url, matrix, wait_ready


CONTROL = 'f2caa7c2f9246040aea1c8f18960d3165227f2b6'


def warm_reference_producer(port, key):
    # Warm the original module before any alert-selection transaction.
    status, body = request(port, key, 'GET', '/_bulk/task/00000000-0000-4000-8000-000000000001')
    if status != 200 or body.get('status') != 'pending':
        raise RuntimeError('Could not initialize the reference producer before selecting alerts')


def check_cold_control(lab, port, key):
    # The first producer import on the old head runs schema setup while
    # the request still has its row-selection transaction open.
    status, _ = request(port, key, 'PUT', '/_bulk/alerts/action?event=BulkWorkerAck',
                        {'action': 'ack'})
    if status != 500 or 'canceling statement due to lock timeout' not in (lab / 'pg.log').read_text():
        raise RuntimeError('The original cold producer did not exhibit the expected relation lock')
    return dict(first_dispatch_http=500, database_lock_timeout_ms=2000)


def issue_key(lab, env, username, scopes, customer=None):
    args = [str(Path(sys.executable).parent / 'alertad'), 'key', '--force',
            '--username', username, '--duration', '3600']
    for scope in scopes:
        args.extend(['--scope', scope])
    if customer:
        args.extend(['--customer', customer])
    value = command(args, dict(env, ADMIN_USERS=username), lab)
    if len(value) != 40:
        raise RuntimeError('Could not provision a disposable credential')
    return value


@contextmanager
def celery_worker(lab, env, source):
    args = [str(Path(sys.executable).parent / 'celery'), '-A', 'alerta.tasks:celery', 'worker',
            '--pool=solo', '--concurrency=1', '--without-gossip', '--without-mingle',
            '--without-heartbeat', '--loglevel=INFO', '--hostname=bulk@localhost']
    log = lab / 'worker.log'
    with daemon(args, env, source, log) as proc:
        wait_ready(proc, lambda: 'bulk@localhost ready.' in log.read_text(errors='replace'))
        yield


def experiment(lab, env, seed_key, cmd, sql, baseline, head):
    results = []
    for name, batches, atomic in [('control', False, False), ('control_no_forwarder', False, False),
                                  ('legacy_selection', False, False),
                                  ('id_selection', True, False), ('revoke_legacy', True, False),
                                  ('revoke_atomic', True, True)]:
        is_control = name.startswith('control')
        revocation = name.startswith('revoke_')
        source = lab / ('baseline' if is_control else 'candidate')
        jobs = name + '_jobs'
        cmd('createdb', '-T', 'seed', name)
        cmd('createdb', jobs)
        (prepare_revoke_fixture if revocation else prepare_fixture)(sql, name)

        # libpq obtains its private socket, user and password from matrix(). Keep
        # credentials out of the broker URLs, command line and returned metrics.
        driver = 'postgresql+psycopg2:///' + jobs
        conf = lab / (name + '.py')
        conf.write_text((lab / 'conf.py').read_text() + f"""
CUSTOMER_VIEWS = True
FASTPATH_BULK_ID_BATCHES = {batches}
FASTPATH_ATOMIC_KEY_USAGE = {atomic}
CELERY_BROKER_URL = {'sqla+' + driver!r}
CELERY_RESULT_BACKEND = {'db+' + driver!r}
""")
        if name == 'control_no_forwarder':
            with conf.open('a') as settings:
                settings.write("PLUGINS = ['remote_ip', 'reject', 'heartbeat', 'blackout']\n")
        url = db_url(name, lab)
        app_env = dict(env, PYTHONPATH=str(source), DATABASE_URL=url, PGOPTIONS='-c lock_timeout=2000',
                       ALERTA_SVR_CONF_FILE=str(conf))
        key = issue_key(lab, app_env, LOGIN, ['read:alerts', 'write:alerts'], 'west')
        with lab_api(source, lab, app_env, key, url) as port:
            if revocation:
                admin = issue_key(lab, app_env, 'bench@example.invalid', ['read:alerts', 'admin:keys'])
                ticket = queue_then_revoke(port, key, admin, sql, name, broker_dbname=jobs)
                with celery_worker(lab, app_env, source):
                    observations = verify_after_restart(port, admin, sql, name, ticket, broker_dbname=jobs)
            else:
                with celery_worker(lab, app_env, source):
                    cold = check_cold_control(lab, port, key) if name == 'control' else None
                    if is_control:
                        warm_reference_producer(port, key)
                    observations = run_case(port, key, sql, name,
                                            expected_mixed_state='success' if is_control else 'failure',
                                            expect_no_updates=name == 'control')
                    if cold:
                        observations['cold_control'] = cold
        results.append(dict(case=name, source=baseline if is_control else head, id_batches=batches,
                            atomic_key_usage=atomic, observations=observations))
    return dict(control=baseline, source=head, postgres=cmd('postgres', '--version'),
                packages={p: version(p) for p in ('celery', 'kombu', 'sqlalchemy', 'psycopg2')},
                worker_pool='solo', worker_concurrency=1, results=results)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    args = parser.parse_args()
    args.rows = 12
    with TemporaryDirectory(prefix='fp-bulk-') as directory:
        print(json.dumps(matrix(Path(directory), args, experiment=experiment, baseline=CONTROL), indent=2))
