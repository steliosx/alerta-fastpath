"""Verify bulk admission, API-key revocation and tenant reassignment with the worker offline."""

from dataclasses import dataclass
import json
import time
from uuid import UUID

from bulk_worker_probe import ACTION_TIMEOUT, LOGIN, _request, _task_location
from pool_matrix import row_id


EVENT = 'BulkRevoke'
NOTE = 'Synthetic desk ACK before key revocation'
ROUTE = '/_bulk/alerts/action?event=BulkRevoke&sort-by=resource'
IDS = tuple(row_id(i) for i in (8, 9, 10))


@dataclass
class _Ticket:
    path: str
    task_id: str
    rows_before_restart: dict
    earlier_jobs: int
    accepted_at: float


def _rows(sql, dbname):
    records = sql(dbname, f"SELECT row_to_json(a) FROM alerts a WHERE event='{EVENT}'")
    rows = {row['id']: row for row in map(json.loads, records.splitlines())}
    if set(rows) != set(IDS):
        raise RuntimeError('Revocation fixture must select exactly seed rows 8, 9 and 10')
    return rows


def prepare_revoke_fixture(sql, dbname):
    ids = ', '.join(f"'{id_}'" for id_ in IDS)
    sql(dbname, f"""
        UPDATE alerts SET event='{EVENT}', customer='west', status='open', severity='major',
            history=ARRAY[ROW(id, '{EVENT}', 'major', 'open', value, text, 'new',
                              create_time, 'seed', timeout)::history]
        WHERE id IN ({ids})
    """)
    for row in _rows(sql, dbname).values():
        if (row['customer'], row['status'], len(row['history']), row['history'][0]['type']) != (
                'west', 'open', 1, 'new'):
            raise RuntimeError('Revocation fixture has an unexpected initial state')


def _broker_counts(sql, dbname, task_id=None):
    # Kombu creates its tables on the first connection and retains consumed rows.
    if sql(dbname, "SELECT to_regclass('kombu_message') IS NOT NULL").strip() == 'f':
        return 0, 0, 0
    match = f"payload::jsonb->'headers'->>'id'='{UUID(task_id)}'" if task_id else 'false'
    counts = sql(dbname, f"""
        SELECT count(*), count(*) FILTER (WHERE {match}),
               count(*) FILTER (WHERE {match} AND visible)
        FROM kombu_message WHERE payload::jsonb->'headers'->>'task'='alerta.tasks.action_alerts'
    """)
    total, matching, pending = map(int, counts.strip().split('|'))
    return total, matching, pending


def queue_then_revoke(port, key, admin_key, sql, dbname, *, broker_dbname=None, timeout=30):
    """Queue once while stopped. Return a private ticket for verify_after_restart."""
    broker = broker_dbname or dbname
    deadline = time.monotonic() + timeout
    before = _rows(sql, dbname)
    earlier_jobs, _, _ = _broker_counts(sql, broker)
    key_ids = sql(dbname, f"""SELECT id FROM keys WHERE "user"='{LOGIN}' AND customer='west'""").splitlines()
    if len(key_ids) != 1:
        raise RuntimeError('Expected exactly one disposable desk key for the west tenant')
    public_id = UUID(key_ids[0].strip())
    payload = {'action': 'ack', 'text': NOTE, 'timeout': ACTION_TIMEOUT}
    status, location, body = _request(port, key, 'PUT', ROUTE, deadline, payload)
    accepted_at = time.monotonic()
    if status != 202 or body.get('status') != 'ok' or body.get('message') != '3 alerts queued for action':
        raise RuntimeError(f'Offline worker dispatch did not queue exactly three alerts (HTTP {status})')
    path, task_id = _task_location(location, port)
    status, _, body = _request(port, key, 'GET', path, deadline)
    if status != 200 or body.get('id') != task_id or body.get('status') != 'pending':
        raise RuntimeError('Offline task did not report PENDING')
    expected_counts = (earlier_jobs + 1, 1, 1)
    if _rows(sql, dbname) != before or _broker_counts(sql, broker, task_id) != expected_counts:
        raise RuntimeError('Expected one waiting broker message and three unchanged alerts')

    status, _, body = _request(port, admin_key, 'DELETE', f'/key/{public_id}', deadline)
    if status != 200 or body.get('status') != 'ok':
        raise RuntimeError(f'Admin key revocation failed (HTTP {status})')
    status, _, _ = _request(port, key, 'PUT', ROUTE, deadline, payload)
    if status != 401:
        raise RuntimeError(f'Revoked desk key received HTTP {status} for a new dispatch')
    if _broker_counts(sql, broker, task_id) != expected_counts:
        raise RuntimeError('Post-revocation dispatch changed the broker queue')
    sql(dbname, f"UPDATE alerts SET customer='east' WHERE id='{IDS[2]}' AND customer='west'")
    before[IDS[2]]['customer'] = 'east'
    if _rows(sql, dbname) != before:
        raise RuntimeError('Expected exactly one customer reassignment before worker restart')
    return _Ticket(path, task_id, before, earlier_jobs, accepted_at)


def verify_after_restart(port, admin_key, sql, dbname, ticket, *, broker_dbname=None, timeout=30):
    """Poll the admitted task and reconcile its stored effects against the offline snapshot."""
    start = time.monotonic()
    deadline = start + timeout
    polls = 0
    while True:
        status, _, body = _request(port, admin_key, 'GET', ticket.path, deadline)
        polls += 1
        if status != 200 or body.get('id') != ticket.task_id:
            raise RuntimeError(f'Admin polling returned an unexpected task response (HTTP {status})')
        state = body.get('status')
        if state == 'success':
            break
        if state not in ('pending', 'received', 'started', 'retry'):
            raise RuntimeError('Queued revocation case failed to complete successfully')
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    terminal_at = time.monotonic()
    after = _rows(sql, dbname)
    before = ticket.rows_before_restart
    if after[IDS[2]] != before[IDS[2]]:
        raise RuntimeError('Worker changed the alert that moved to the east tenant')
    for alert_id in IDS[:2]:
        row = after[alert_id]
        history = row['history']
        if (row['customer'], row['status']) != ('west', 'ack') or history[2:] != before[alert_id]['history']:
            raise RuntimeError('Worker did not persist one ACK and its status transition per west alert')
        for entry, kind in zip(history[:2], ('status', 'ack'), strict=True):
            if (entry['id'], entry['event'], entry['type'], entry['status'], entry['user'],
                    entry['text'], entry['timeout']) != (alert_id, EVENT, kind, 'ack', LOGIN, NOTE, ACTION_TIMEOUT):
                raise RuntimeError('Stored revocation-case history has the wrong action, actor or text')
    counts = _broker_counts(sql, broker_dbname or dbname, ticket.task_id)
    if counts != (ticket.earlier_jobs + 1, 1, 0):
        raise RuntimeError('Expected exactly one consumed bulk message and no duplicate admission')
    return {
        'queued': 3, 'worker_offline_state': 'pending', 'offline_updates': 0,
        'revocation_http': 200, 'post_revocation_submit_http': 401, 'extra_jobs_after_revocation': 0,
        'task_state': state, 'verified_west_acks': 2, 'unchanged_reassigned_east': 1, 'polls': polls,
        'post_202_to_terminal_ms': round(1000 * (terminal_at - ticket.accepted_at), 3),
        'first_post_restart_poll_to_terminal_ms': round(1000 * (terminal_at - start), 3),
    }
