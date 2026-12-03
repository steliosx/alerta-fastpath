"""Interrupt one disposable solo worker between two committed bulk alert actions."""

from contextlib import closing
from pathlib import Path
import signal
from subprocess import Popen
import time
from urllib.parse import urlencode

import psycopg2

from bulk_worker_probe import (ACTION_TIMEOUT, ALL_VALID, MIXED, _initial_rows, _request,
                               _rows, _task_location, _verify_effects)
from bulk_worker_revoke import _broker_counts
from pool_matrix import db_url, row_id


NOTE = 'Synthetic interrupt-and-reconcile ACK'
OBSERVATION_SECONDS = 4


def _submit(port, key, filters, nodes):
    query = urlencode(dict(filters, **{'sort-by': 'resource'}))
    deadline = time.monotonic() + 30
    code, _, body = _request(port, key, 'GET', '/alerts?' + query, deadline)
    if (code != 200 or body.get('total') != len(nodes)
            or [row['id'] for row in body.get('alerts', [])] != [row_id(n) for n in nodes]):
        raise RuntimeError('Interruption case selected unexpected west IDs or execution order')
    code, location, body = _request(port, key, 'PUT', '/_bulk/alerts/action?' + query, deadline,
                                    {'action': 'ack', 'text': NOTE, 'timeout': ACTION_TIMEOUT})
    if code != 202 or body.get('message') != f'{len(nodes)} alerts queued for action':
        raise RuntimeError(f'Interruption case failed to queue the selected alerts (HTTP {code})')
    return _task_location(location, port)


def _state(port, key, task, deadline):
    path, task_id = task
    code, _, body = _request(port, key, 'GET', path, deadline)
    if code != 200 or body.get('id') != task_id:
        raise RuntimeError(f'Unexpected interrupted-job result response (HTTP {code})')
    return body['status']


def _await_success(port, key, task):
    deadline = time.monotonic() + 30
    while True:
        state = _state(port, key, task, deadline)
        if state == 'success':
            return state
        if state not in ('pending', 'received', 'started', 'retry'):
            raise RuntimeError('Replacement worker did not successfully finish the new task')
        time.sleep(0.05)


def _original_evidence(port, key, sql, jobs, task):
    _, task_id = task
    _, copies, visible = _broker_counts(sql, jobs, task_id)
    if not copies:
        raise RuntimeError('The interrupted task has no retained Kombu broker record')
    stored = sql(jobs, f"SELECT status FROM celery_taskmeta WHERE task_id='{task_id}'")
    return dict(api_state=_state(port, key, task, time.monotonic() + 5),
                stored_result_state=stored.strip().lower() or None,
                broker_messages=copies, visible_messages=visible)


def run_interruption(lab, env, source, port, key, sql, dbname, jobs, worker_context):
    """Require the six-row bulk probe fixture in a new app database and an empty broker."""
    initial = _initial_rows(sql, dbname)
    tag = 'bulk-interruption-original'
    original_env = dict(env, PGAPPNAME=tag,
                        PGOPTIONS=env.get('PGOPTIONS', '') + ' -c client_connection_check_interval=100ms')
    with worker_context(lab, original_env, source) as proc:
        if (not isinstance(proc, Popen) or Path(proc.args[0]).name != 'celery'
                or 'alerta.tasks:celery' not in proc.args or '--pool=solo' not in proc.args
                or proc.poll() is not None):
            raise RuntimeError('Interruption requires the disposable solo Celery child')
        with closing(psycopg2.connect(db_url(dbname, lab), user=env['PGUSER'], password=env['PGPASSWORD'],
                                      connect_timeout=3, options='-c statement_timeout=3s')) as locker:
            with locker.cursor() as cur:
                cur.execute('SELECT id FROM alerts WHERE id=%s FOR UPDATE NOWAIT', (row_id(2),))
                if cur.fetchone() != (row_id(2),):
                    raise RuntimeError('Could not lock the second target row')
            original = _submit(port, key, {'event': ALL_VALID}, (1, 2))
            deadline = time.monotonic() + 12
            while True:
                waiters = sql(dbname, f"""
                    SELECT pid FROM pg_stat_activity
                    WHERE datname=current_database() AND application_name='{tag}' AND wait_event_type='Lock'
                      AND {locker.get_backend_pid()}=ANY(pg_blocking_pids(pid))
                """).splitlines()
                if waiters:
                    break
                if proc.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError('Worker did not block on the locked second target')
                time.sleep(0.025)
            if len(waiters) != 1:
                raise RuntimeError('Expected exactly one blocked worker connection')
            partial = _rows(sql, dbname)
            _verify_effects(initial, partial, (1,), NOTE)
            proc.kill()
            if proc.wait(timeout=5) != -signal.SIGKILL:
                raise RuntimeError('The disposable worker did not exit from the test interruption')
            # Keep the row locked until the disconnected PostgreSQL client is gone.
            deadline = time.monotonic() + 30
            while sql(dbname, f"SELECT count(*) FROM pg_stat_activity WHERE pid={int(waiters[0])}") != '0':
                if time.monotonic() >= deadline:
                    raise RuntimeError('PostgreSQL did not release the interrupted worker connection')
                time.sleep(0.05)
    if _rows(sql, dbname) != partial:
        raise RuntimeError('Additional alert changes appeared after the interrupted worker exited')
    after_kill = _original_evidence(port, key, sql, jobs, original)
    with worker_context(lab, env, source):
        canary = _submit(port, key, {'event': MIXED, 'resource': 'node-5'}, (5,))
        canary_state = _await_success(port, key, canary)
        started = time.monotonic()
        deadline = started + OBSERVATION_SECONDS
        while time.monotonic() < deadline:
            if _state(port, key, original, deadline + 1) in ('success', 'failure'):
                break
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))
        observed_ms = round(1000 * (time.monotonic() - started), 3)
        after_restart = _original_evidence(port, key, sql, jobs, original)
        rows = _rows(sql, dbname)
        auto_completed = rows[row_id(2)]['status'] == 'ack'
        _verify_effects(initial, rows, (1, 2, 5) if auto_completed else (1, 5), NOTE)
        recovery_state = None
        if not auto_completed:
            if after_restart['visible_messages']:
                raise RuntimeError('The original job is still waiting in the broker')
            recovery = _submit(port, key, {'event': ALL_VALID, 'resource': 'node-2', 'status': 'open'}, (2,))
            recovery_state = _await_success(port, key, recovery)
        final = _rows(sql, dbname)
        _verify_effects(initial, final, (1, 2, 5), NOTE)
        if final[row_id(1)] != partial[row_id(1)]:
            raise RuntimeError('Recovery changed the first committed alert a second time')
        final_original = _original_evidence(port, key, sql, jobs, original)
    return {
        'accepted_items': 2, 'committed_at_interruption': 1, 'worker_block_confirmed': True,
        'original_after_exit': after_kill, 'replacement_canary_state': canary_state,
        'observed_after_canary_ms': observed_ms, 'original_after_replacement': after_restart,
        'remaining_ack_observed_before_resubmission': auto_completed, 'recovery_task_state': recovery_state,
        'recovery_items_submitted': int(recovery_state is not None), 'original_after_recovery': final_original,
        'final_verified_target_acks': 2, 'first_committed_row_unchanged': True, 'unchanged_east_controls': 2,
    }
