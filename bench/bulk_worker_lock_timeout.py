"""Prove that one SQL lock timeout does not prevent a later tenant-scoped ACK."""

from contextlib import closing

import psycopg2

from bulk_worker_probe import ALL_VALID, _dispatch, _initial_rows, _rows, _verify_effects
from pool_matrix import db_url, row_id


CONTROL = 'a1a117d25b4114da342498ea1ed03075ecad14e8'
NOTE = 'Synthetic ACK after SQL lock timeout'
LOCK_TIMEOUT_MS = 1500


def run_lock_timeout(lab, env, port, key, sql, dbname, *, control):
    before = _initial_rows(sql, dbname)
    pg_log = lab / 'pg.log'
    offset = pg_log.stat().st_size
    with closing(psycopg2.connect(db_url(dbname, lab), user=env['PGUSER'], password=env['PGPASSWORD'],
                                  connect_timeout=3, options='-c statement_timeout=3s')) as locker:
        # Hold only the first west row for the entire job. Both west rows are
        # readable by the producer and worker. No unrelated row needs this lock.
        with locker.cursor() as cur:
            cur.execute('SELECT id FROM alerts WHERE id=%s FOR UPDATE NOWAIT', (row_id(1),))
            if cur.fetchone() != (row_id(1),):
                raise RuntimeError('The first west alert could not be locked')
        task_path, metrics = _dispatch(port, key, ALL_VALID, NOTE, timeout=30)
        after = _rows(sql, dbname)
    _verify_effects(before, after, () if control else (2,), NOTE)
    if metrics['task_state'] != 'failure':
        raise RuntimeError('The partially blocked job must report failure')
    with pg_log.open('rb') as log:
        log.seek(offset)
        if b'canceling statement due to lock timeout' not in log.read():
            raise RuntimeError('PostgreSQL did not report the fixture lock timeout')
    return task_path.rsplit('/', 1)[1], dict(
        queued=metrics['queued'], task_state=metrics['task_state'], lock_timeout_ms=LOCK_TIMEOUT_MS,
        postgres_lock_timeout_observed=True, blocked_alert_unchanged=True,
        subsequent_west_acks=int(not control), unchanged_east_controls=2,
    )


def check_task_error(lab, task_id, *, control):
    # Check the task-specific diagnostic after the harness has joined the worker.
    # Only the derived outcome goes in the public evidence.
    log = (lab / 'worker.log').read_text(errors='replace')
    error = ('InFailedSqlTransaction(' if control else
             "RuntimeError('Bulk action failed on 1 of 2 selected alerts.')")
    if not any('action_alerts[' + task_id + ']' in line and error in line for line in log.splitlines()):
        raise RuntimeError('The worker did not report the expected task-specific error')
    return 'aborted_transaction_on_next_lookup' if control else 'count_only_one_of_two'
