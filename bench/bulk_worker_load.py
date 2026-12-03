"""Measure one authenticated desk client's ACK latency during a real Celery bulk job."""

import json
import time

from bulk_worker_probe import ACTION_TIMEOUT, LOGIN, _request, _task_location
from duplicate_ingest import metrics
from pool_matrix import row_id


BULK_EVENT = 'LoadBulk'
DESK_EVENT = 'LoadDesk'
BULK = range(1001, 1641)
EAST = range(BULK.stop, BULK.stop + 8)
WARM = range(EAST.stop, EAST.stop + 4)
IDLE = range(WARM.stop, WARM.stop + 144)
LOADED = range(IDLE.stop, IDLE.stop + 144)
BULK_NOTE = 'Synthetic bulk ACK'
DESK_NOTE = 'Synthetic foreground ACK'
GROUP_SIZE = 8


def prepare_load_fixture(sql, dbname):
    """Populate a fresh pool_matrix clone without replacing its seed rows or indexes."""
    sql(dbname, f"""
        WITH fixture AS (
            SELECT i, md5('pool-' || i)::uuid::text AS id,
                   CASE WHEN i < {EAST.stop} THEN '{BULK_EVENT}' ELSE '{DESK_EVENT}' END AS event,
                   CASE WHEN i BETWEEN {EAST.start} AND {EAST.stop - 1} THEN 'east' ELSE 'west' END AS customer,
                   timestamp '2025-01-01' + i * interval '1 second' AS t
            FROM generate_series({BULK.start}, {LOADED.stop - 1}) AS i
        )
        INSERT INTO alerts (id, resource, event, customer, environment, severity, correlate, status,
            service, "group", value, text, tags, attributes, origin, type, create_time, timeout,
            duplicate_count, repeat, previous_severity, trend_indication, receive_time,
            last_receive_id, last_receive_time, update_time, history)
        SELECT id, 'load-' || i, event, customer, 'Production', 'major', '{{}}', 'open',
            ARRAY['Monitoring'], 'lab', '1', 'Synthetic seed', '{{}}', '{{}}', 'bulk-load',
            'exceptionAlert', t, 86400, 0, false, 'major', 'noChange', t, id, t, t,
            ARRAY[ROW(id, event, 'major', 'open', '1', 'Synthetic seed', 'new', t, 'seed', 86400)::history]
        FROM fixture
    """)
    sql(dbname, 'ANALYZE alerts')


def _snapshot(sql, dbname):
    # Include the original seed rows so unexpected mutations outside the fixture are visible.
    raw = sql(dbname, 'SELECT row_to_json(a) FROM alerts a')
    return {row['id']: row for row in map(json.loads, raw.splitlines())}


def _progress(sql, dbname):
    # The worker commits an ACK history entry and then a status entry. Count complete items.
    return int(sql(dbname, f"""
        SELECT count(*) FROM alerts
        WHERE customer='west' AND event='{BULK_EVENT}' AND status='ack' AND (history[1]).type='status'
    """))


def _ack(port, key, number, deadline):
    path = '/alert/' + row_id(number) + '/action'
    payload = {'action': 'ack', 'text': DESK_NOTE, 'timeout': ACTION_TIMEOUT}
    start = time.monotonic()
    status, _, body = _request(port, key, 'PUT', path, deadline, payload)
    elapsed = time.monotonic() - start
    if status != 200 or body.get('status') != 'ok':
        raise RuntimeError(f'Foreground ACK failed on load-{number} (HTTP {status})')
    return elapsed


def _latencies(samples):
    if not samples:
        return {'samples': 0}
    distribution = metrics(samples, sum(samples))['latency_ms']
    if len(samples) < 100:
        del distribution['p99']
    if len(samples) < 20:
        del distribution['p95']
    return {'samples': len(samples), 'latency_ms': distribution}


def _wait_for_bulk(port, key, task_path, task_id, deadline):
    while True:
        status, _, body = _request(port, key, 'GET', task_path, deadline)
        state = body.get('status')
        if status != 200 or body.get('id') != task_id:
            raise RuntimeError(f'Load job poll returned an unexpected response (HTTP {status})')
        if state == 'success':
            return
        if state not in ('pending', 'received', 'started', 'retry'):
            raise RuntimeError('Load job did not complete successfully')
        time.sleep(.05)


def _loaded(port, key, sql, dbname, deadline):
    payload = {'action': 'ack', 'text': BULK_NOTE, 'timeout': ACTION_TIMEOUT}
    start = time.monotonic()
    status, location, body = _request(port, key, 'PUT', f'/_bulk/alerts/action?event={BULK_EVENT}&sort-by=resource',
                                      deadline, payload)
    accepted = time.monotonic()
    if (status != 202 or body.get('status') != 'ok'
            or body.get('message') != f'{len(BULK)} alerts queued for action'):
        raise RuntimeError(f'Expected exactly {len(BULK)} scoped bulk targets (HTTP {status})')
    path, task_id = _task_location(location, port)
    count = _progress(sql, dbname)
    while count == 0:
        if time.monotonic() >= deadline:
            raise TimeoutError('No bulk item completed before the load deadline')
        time.sleep(.025)
        count = _progress(sql, dbname)
    first_count = count
    last_partial = count if count < len(BULK) else None

    # All requests start after the first committed item. A progress read after each
    # group proves its last response preceded the final commit if any item is left.
    # Discard the entire boundary group if that read already observes completion.
    attempted = 0
    samples = []
    while count < len(BULK) and attempted < len(LOADED):
        group = LOADED[attempted:attempted + GROUP_SIZE]
        durations = [_ack(port, key, n, deadline) for n in group]
        attempted += len(group)
        count = _progress(sql, dbname)
        if count < len(BULK):
            samples.extend(durations)
            last_partial = count
    desk_ended = time.monotonic()
    _wait_for_bulk(port, key, path, task_id, deadline)
    finished = time.monotonic()
    return {
        'foreground': _latencies(samples),
        'attempted': attempted,
        'uncertified_boundary_samples': attempted - len(samples),
        'bulk_completed_at_first_observation': first_count,
        'bulk_completed_after_last_certified_group': last_partial if samples else None,
        'bulk_completed_at_desk_stop': count,
        'producer_202_ms': round((accepted - start) * 1000, 3),
        'end_to_observed_success_ms': round((finished - start) * 1000, 3),
        'post_desk_to_observed_success_ms': round((finished - desk_ended) * 1000, 3),
    }


def _verify(before, after, attempted):
    if before.keys() != after.keys():
        raise RuntimeError('Load run changed alert membership')
    bulk = {row_id(n) for n in BULK}
    desk = {row_id(n) for ns in (WARM, IDLE, LOADED[:attempted]) for n in ns}
    for alert_id, old in before.items():
        row = after[alert_id]
        if alert_id not in bulk and alert_id not in desk:
            if old != row:
                raise RuntimeError('Load run changed an east, unattempted or unrelated row')
            continue
        is_bulk = alert_id in bulk
        types = ('status', 'ack') if is_bulk else ('ack',)
        note = BULK_NOTE if is_bulk else DESK_NOTE
        event = BULK_EVENT if is_bulk else DESK_EVENT
        if (row['customer'], row['event'], row['status']) != ('west', event, 'ack'):
            raise RuntimeError('Load run persisted an incorrect tenant, event or status')
        if row['attributes'] != old['attributes'] or set(row['tags']) != set(old['tags']):
            raise RuntimeError('An ACK changed alert metadata in the default hook chain')
        history = row['history']
        if history[len(types):] != old['history']:
            raise RuntimeError('Load run did not preserve initial history and exact entry count')
        for entry, kind in zip(history, types):
            fields = ('id', 'event', 'status', 'type', 'user', 'text', 'timeout')
            if tuple(entry[f] for f in fields) != (alert_id, event, 'ack', kind, LOGIN, note, ACTION_TIMEOUT):
                raise RuntimeError('Load run persisted incorrect history, actor, text or timeout')


def run_loaded_desk(port, key, sql, dbname, *, idle_first=True, timeout=180):
    before = _snapshot(sql, dbname)
    for group, event, customer in ((BULK, BULK_EVENT, 'west'), (EAST, BULK_EVENT, 'east'),
                                   (range(WARM.start, LOADED.stop), DESK_EVENT, 'west')):
        for n in group:
            row = before[row_id(n)]
            if (row['resource'], row['event'], row['customer'], row['status']) != (f'load-{n}', event, customer, 'open'):
                raise RuntimeError('Load run requires a fresh clone of the expected fixture')
            if len(row['history']) != 1 or row['history'][0]['type'] != 'new':
                raise RuntimeError('Load fixture must start with one new history record per alert')
    deadline = time.monotonic() + timeout
    for n in WARM:
        _ack(port, key, n, deadline)
    result = {'idle_first': idle_first}
    for phase in (('idle', 'loaded') if idle_first else ('loaded', 'idle')):
        if phase == 'idle':
            result['idle'] = _latencies([_ack(port, key, n, deadline) for n in IDLE])
        else:
            result['loaded'] = _loaded(port, key, sql, dbname, deadline)
    attempted = result['loaded']['attempted']
    _verify(before, _snapshot(sql, dbname), attempted)
    result['verified_rows'] = {'bulk_acked': len(BULK), 'east_unchanged': len(EAST),
                               'desk_acked': len(WARM) + len(IDLE) + attempted, 'warmup_acks': len(WARM)}
    return result
