"""Exercise authenticated bulk actions on a disposable PostgreSQL broker, worker and API."""

import argparse
from contextlib import contextmanager
from importlib.metadata import version
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import bulk_worker_lock_timeout as lock_trial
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
def celery_worker(lab, env, source, *, soft_limit=None):
    args = [str(Path(sys.executable).parent / 'celery'), '-A', 'alerta.tasks:celery', 'worker',
            '--pool=prefork' if soft_limit else '--pool=solo', '--concurrency=1', '--without-gossip', '--without-mingle',
            '--without-heartbeat', '--loglevel=INFO', '--hostname=bulk@localhost']
    if soft_limit:
        args.extend([f'--soft-time-limit={soft_limit}', f'--time-limit={soft_limit + 12}'])
    log = lab / 'worker.log'
    worker_env = dict(env, PGAPPNAME=env.get('PGAPPNAME', 'fastpath-bulk-worker'))
    with daemon(args, worker_env, source, log) as proc:
        wait_ready(proc, lambda: 'bulk@localhost ready.' in log.read_text(errors='replace'))
        yield proc


@contextmanager
def worker_lab(lab, env, cmd, name, source, *, batches, atomic=False, without_forwarder=False,
               lock_timeout_ms=2000, api_pool_size=4):
    jobs = name + '_jobs'
    cmd('createdb', '-T', 'seed', name)
    cmd('createdb', jobs)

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
    if without_forwarder:
        with conf.open('a') as settings:
            settings.write("PLUGINS = ['remote_ip', 'reject', 'heartbeat', 'blackout']\n")
    url = db_url(name, lab)
    app_env = dict(env, PYTHONPATH=str(source), DATABASE_URL=url, PGOPTIONS=f'-c lock_timeout={lock_timeout_ms}',
                   ALERTA_SVR_CONF_FILE=str(conf))
    key = issue_key(lab, app_env, LOGIN, ['read:alerts', 'write:alerts'], 'west')
    with lab_api(source, lab, app_env, key, url, pool_size=api_pool_size) as port:
        yield port, key, jobs, app_env


def experiment(lab, env, seed_key, cmd, sql, baseline, head):
    results = []
    for name, batches, atomic in [('control', False, False), ('control_no_forwarder', False, False),
                                  ('legacy_selection', False, False),
                                  ('id_selection', True, False), ('revoke_legacy', True, False),
                                  ('revoke_atomic', True, True)]:
        is_control = name.startswith('control')
        revocation = name.startswith('revoke_')
        source = lab / ('baseline' if is_control else 'candidate')
        with worker_lab(lab, env, cmd, name, source, batches=batches, atomic=atomic,
                        without_forwarder=name == 'control_no_forwarder') as (port, key, jobs, app_env):
            (prepare_revoke_fixture if revocation else prepare_fixture)(sql, name)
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


def interruption_experiment(lab, env, seed_key, cmd, sql, baseline, head):
    from bulk_worker_interruption import run_interruption
    source = lab / 'candidate'
    name = 'interrupted'
    with worker_lab(lab, env, cmd, name, source, batches=True, lock_timeout_ms=25000) as (port, key, jobs, app_env):
        prepare_fixture(sql, name)
        outcome = run_interruption(lab, app_env, source, port, key, sql, name, jobs, celery_worker)
    return dict(source=head, postgres=cmd('postgres', '--version'), observations=outcome)


def lock_experiment(lab, env, seed_key, cmd, sql, baseline, head):
    results = []
    for i, (control, batches, pool_size) in enumerate((
        (True, False, 0),
        (False, False, 0), (False, True, 0),
        (False, False, 1), (False, True, 1),
    )):
        name = f'item_lock_{i}'
        source = lab / ('baseline' if control else 'candidate')
        with worker_lab(lab, env, cmd, name, source, batches=batches,
                        lock_timeout_ms=lock_trial.LOCK_TIMEOUT_MS) as (port, key, jobs, app_env):
            prepare_fixture(sql, name)
            with celery_worker(lab, dict(app_env, LAB_POOL_SIZE=str(pool_size)), source):
                task_id, outcome = lock_trial.run_lock_timeout(lab, app_env, port, key, sql, name, control=control)
            outcome['worker_error'] = lock_trial.check_task_error(sql, jobs, task_id, control=control)
        results.append(dict(source=baseline if control else head, id_batches=batches,
                            worker_pool_size=pool_size, observations=outcome))
    return dict(control=baseline, source=head, postgres=cmd('postgres', '--version'), results=results)


def desk_experiment(lab, env, seed_key, cmd, sql, baseline, head):
    from bulk_worker_load import prepare_load_fixture, run_loaded_desk
    source = lab / 'candidate'
    results = []
    for i, batches in enumerate((False, True, True, False)):
        name = f'desk_{i}'
        idle_first = i < 2
        with worker_lab(lab, env, cmd, name, source, batches=batches) as (port, key, jobs, app_env):
            prepare_load_fixture(sql, name)
            with celery_worker(lab, app_env, source):
                observations = run_loaded_desk(port, key, sql, name, idle_first=idle_first)
        results.append(dict(id_batches=batches, idle_first=idle_first, observations=observations))
    return dict(source=head, postgres=cmd('postgres', '--version'), results=results)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    from bulk_worker_deadline import CONTROL as DEADLINE_CONTROL, deadline_experiment
    scenarios = {'soft-limit': deadline_experiment, 'completion': experiment, 'interruption': interruption_experiment, 'desk-load': desk_experiment,
                 'lock-timeout': lock_experiment}
    parser.add_argument('--scenario', choices=scenarios, default='completion')
    args = parser.parse_args()
    args.rows = 12
    with TemporaryDirectory(prefix='fp-bulk-') as directory:
        baseline = {'lock-timeout': lock_trial.CONTROL, 'soft-limit': DEADLINE_CONTROL}.get(args.scenario, CONTROL)
        print(json.dumps(matrix(Path(directory), args, experiment=scenarios[args.scenario], baseline=baseline), indent=2))
