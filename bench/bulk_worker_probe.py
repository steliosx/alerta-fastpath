"""Check real bulk action dispatch, task polling and persisted per-alert effects."""

from contextlib import closing
from http.client import HTTPConnection
import json
import time
from urllib.parse import urlencode, urlsplit
from uuid import UUID

from pool_matrix import row_id


ALL_VALID = 'BulkWorkerAck'
MIXED = 'BulkWorkerMixedAck'
LOGIN = 'bulk-desk@example.invalid'
ACTION_TIMEOUT = 600
# The closed row sorts first in the mixed job. A worker must still process node-5.
FIXTURE = (
    (1, ALL_VALID, 'west', 'open'),
    (2, ALL_VALID, 'west', 'open'),
    (3, ALL_VALID, 'east', 'open'),
    (4, MIXED, 'west', 'closed'),
    (5, MIXED, 'west', 'open'),
    (6, MIXED, 'east', 'open'),
)


def prepare_fixture(sql, dbname):
    """Assign six existing pool_matrix seed rows to two independent ACK cases."""
    values = ', '.join(f"('node-{n}', '{event}', '{customer}', '{status}')"
                       for n, event, customer, status in FIXTURE)
    sql(dbname, f"""
        UPDATE alerts AS a
        SET event=f.event, customer=f.customer, status=f.status, severity='major',
            history=ARRAY[ROW(a.id, f.event, 'major', f.status, a.value,
                a.text, 'new', a.create_time, 'seed', a.timeout)::history]
        FROM (VALUES {values}) AS f(resource, event, customer, status)
        WHERE a.resource=f.resource
    """)
    _initial_rows(sql, dbname)


def _rows(sql, dbname):
    records = sql(dbname, f"""
        SELECT row_to_json(a) FROM alerts a
        WHERE a.event IN ('{ALL_VALID}', '{MIXED}') ORDER BY a.id
    """)
    rows = [json.loads(line) for line in records.splitlines()]
    if {row['id'] for row in rows} != {row_id(n) for n, *_ in FIXTURE}:
        raise RuntimeError('Bulk probe fixture IDs differ from the six expected seed IDs')
    return {row['id']: row for row in rows}


def _initial_rows(sql, dbname):
    rows = _rows(sql, dbname)
    for n, event, customer, status in FIXTURE:
        row = rows[row_id(n)]
        if (row['resource'], row['event'], row['customer'], row['status']) != (
                f'node-{n}', event, customer, status):
            raise RuntimeError(f'Unexpected bulk fixture state for node-{n}')
        history = row['history']
        if len(history) != 1 or (history[0]['id'], history[0]['event'], history[0]['type'],
                                 history[0]['status']) != (row['id'], event, 'new', status):
            raise RuntimeError(f'Unexpected initial history for node-{n}')
    return rows


def _request(port, key, method, path, deadline, payload=None):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError('Bulk probe deadline expired')
    headers = {'Accept': 'application/json', 'Content-Type': 'application/json'}
    if key:
        headers['Authorization'] = 'Key ' + key
    with closing(HTTPConnection('127.0.0.1', port, timeout=remaining)) as conn:
        conn.request(method, path, body=json.dumps(payload) if payload is not None else None,
                     headers=headers)
        response = conn.getresponse()
        body = response.read(65537)
        if time.monotonic() > deadline:
            raise TimeoutError('Bulk probe HTTP response exceeded the deadline')
        if len(body) > 65536:
            raise RuntimeError('Bulk probe received an oversized response')
        return response.status, response.getheader('Location'), json.loads(body)


def _task_location(location, port):
    url = urlsplit(location or '')
    prefix = '/_bulk/task/'
    if (url.scheme, url.netloc) not in (('', ''), ('http', f'127.0.0.1:{port}')):
        raise RuntimeError('Bulk dispatch returned a task Location outside this lab')
    if not url.path.startswith(prefix) or url.fragment or url.query:
        raise RuntimeError('Bulk dispatch returned an invalid task Location')
    task_id = url.path[len(prefix):]
    if str(UUID(task_id)) != task_id:
        raise RuntimeError('Bulk dispatch returned a noncanonical task ID')
    return url.path, task_id


def _dispatch(port, key, event, note, timeout, *, expected=None):
    query = urlencode({'event': event, 'sort-by': 'resource'})
    status, _, selection = _request(port, key, 'GET', '/alerts?' + query, time.monotonic() + timeout)
    if expected is None:
        expected = [row_id(n) for n, kind, customer, _ in FIXTURE if kind == event and customer == 'west']
    if (status != 200 or selection.get('total') != len(expected)
            or [row['id'] for row in selection.get('alerts', [])] != expected):
        raise RuntimeError(f'{event} list did not return exactly the ordered west IDs')

    path = '/_bulk/alerts/action?' + query
    start = time.monotonic()
    deadline = start + timeout
    status, location, body = _request(port, key, 'PUT', path, deadline,
                                     {'action': 'ack', 'text': note, 'timeout': ACTION_TIMEOUT})
    accepted = time.monotonic()
    if status != 202 or body.get('status') != 'ok' or body.get('message') != f'{len(expected)} alerts queued for action':
        raise RuntimeError(f'{event} dispatch did not acknowledge the selected alerts (HTTP {status})')
    task_path, task_id = _task_location(location, port)
    polls = 0
    while True:
        status, _, body = _request(port, key, 'GET', task_path, deadline)
        polls += 1
        if status != 200 or body.get('id') != task_id:
            raise RuntimeError(f'{event} task poll returned an unexpected response (HTTP {status})')
        state = body.get('status')
        if state in ('success', 'failure'):
            break
        if state not in ('pending', 'received', 'started', 'retry'):
            raise RuntimeError(f'{event} task poll returned an unexpected state')
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    finished = time.monotonic()
    return task_path, {
        'queued': len(expected), 'task_state': state, 'polls': polls,
        'producer_202_ms': round((accepted - start) * 1000, 3),
        'post_202_to_terminal_ms': round((finished - accepted) * 1000, 3),
        'end_to_end_ms': round((finished - start) * 1000, 3),
    }


def _verify_effects(before, after, updated, note):
    for n, event, customer, _ in FIXTURE:
        alert_id = row_id(n)
        old, new = before[alert_id], after[alert_id]
        if n not in updated:
            if new != old:
                raise RuntimeError(f'Bulk action changed the control row node-{n}')
            continue
        if (new['id'], new['event'], new['customer'], new['status']) != (alert_id, event, customer, 'ack'):
            raise RuntimeError(f'Bulk action persisted incorrect state for node-{n}')
        history = new['history']
        if history[2:] != old['history'] or len(history) != len(old['history']) + 2:
            raise RuntimeError(f'Bulk action did not append exactly two history entries for node-{n}')
        for entry, change_type in zip(history, ('status', 'ack')):
            expected = (alert_id, event, 'ack', change_type, LOGIN, note, ACTION_TIMEOUT)
            fields = ('id', 'event', 'status', 'type', 'user', 'text', 'timeout')
            if tuple(entry[field] for field in fields) != expected:
                raise RuntimeError(f'Bulk action persisted incorrect {change_type} history for node-{n}')


def run_case(port, key, sql, dbname, *, timeout=30, expected_mixed_state='failure',
             expect_no_updates=False):
    """Exercise both jobs on one fresh DB clone. Set expected_mixed_state for the legacy control."""
    if expected_mixed_state not in ('success', 'failure'):
        raise ValueError('expected_mixed_state must be success or failure')
    before = _initial_rows(sql, dbname)
    status, _, _ = _request(port, None, 'PUT', '/_bulk/alerts/action', time.monotonic() + timeout, {})
    if status not in (401, 403):
        raise RuntimeError(f'Bulk producer allowed anonymous access (HTTP {status})')
    results = {}
    for name, event, updated, state in (
        ('all_valid', ALL_VALID, (1, 2), 'success'),
        ('mixed', MIXED, (5,), expected_mixed_state),
    ):
        note = f'Synthetic desk ACK for {event}'
        if expect_no_updates:
            updated = ()
        task_path, metrics = _dispatch(port, key, event, note, timeout)
        after = _rows(sql, dbname)
        _verify_effects(before, after, updated, note)
        if metrics['task_state'] != state:
            raise RuntimeError(f"{event} task reported {metrics['task_state']} with "
                               f"{len(updated)}/2 updates (expected {state})")
        status, _, _ = _request(port, None, 'GET', task_path, time.monotonic() + timeout)
        if status not in (401, 403):
            raise RuntimeError(f'Bulk result endpoint allowed anonymous access (HTTP {status})')
        rejected = metrics['queued'] - len(updated)
        metrics.update(verified_updates=len(updated), items_without_update=rejected, unchanged_east_controls=1,
                       false_success=metrics['task_state'] == 'success' and rejected > 0)
        results[name] = metrics
        before = after
    return results
