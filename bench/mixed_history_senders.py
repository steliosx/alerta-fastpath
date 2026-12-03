"""Authenticated history under concurrent first-party receiver traffic, on isolated physical clones."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from hashlib import sha256
from http.client import HTTPConnection
from itertools import permutations
import json
import os
from pathlib import Path
import re
import socket
import sys
import tempfile
from threading import Event
from time import perf_counter, sleep

import psycopg2
from psycopg2 import sql

from indexed_history_product import http, prepare

ARMS = ('flat_unindexed', 'flat_indexed', 'indexed_read')
ROUTES = ('zabbix', 'generic')
ROLES = ('admin', 'acme')
PROFILE = {'veeam': {'fields': {'resource': 'object.name', 'event': 'alarm', 'severity': 'state'},
                     'severities': {'Error': 'major', 'OK': 'normal'}, 'service': 'Backup'}}
SIZE = 1000
DEPTH = 100


def connect(lab, database):
    conn = psycopg2.connect(http.db_url(database, lab))
    conn.autocommit = True
    return conn


def scalar(cur, statement, params=()):
    cur.execute(statement, params)
    return cur.fetchone()[0]


def sender_request(port, key, route, sequence):
    if route == 'zabbix':
        path = '/webhooks/zabbix'
        payload = {'host': 'mixed-zabbix', 'trigger_id': '7', 'event_id': str(sequence + 100),
                   'event_value': 1, 'event_nseverity': 5}
    else:
        path = '/webhooks/generic/veeam'
        payload = {'object': {'name': 'mixed-generic'}, 'alarm': 'Backup', 'state': 'Error'}
    conn = HTTPConnection('127.0.0.1', port, timeout=30)
    try:
        start = perf_counter()
        conn.request('POST', path, body=json.dumps(payload), headers={'Authorization': 'Key ' + key,
                     'Content-Type': 'application/json', 'Accept-Encoding': 'identity'})
        response = conn.getresponse()
        body = response.read(http.MAX_BODY + 1)
        end = perf_counter()
        if response.status != 201 or len(body) > http.MAX_BODY:
            raise ValueError(f'{route} HTTP status {response.status}')
        doc = json.loads(body)
        alert = doc['alert']
        if (doc['status'] != 'ok' or doc['id'] != alert['id'] or alert['customer'] != 'east'
                or alert['resource'] != 'mixed-' + route or alert['duplicateCount'] != sequence
                or (sequence and (not alert['repeat'] or len(alert['history']) != DEPTH))
                or (route == 'zabbix' and alert['attributes']['zabbixEventId'] != str(sequence + 100))):
            raise ValueError(f'{route} synthetic receipt did not match its submitted event')
        return alert, start, end
    finally:
        conn.close()


@contextmanager
def server(lab, env, database, arm, key):
    package = lab / 'projected'
    active = arm == 'indexed_read'
    env = dict(env, DATABASE_URL=http.db_url(database, lab), PYTHONPATH=str(package), LAB_SOURCE=str(package),
               LAB_FLAG='on' if active else 'off', EXPECTED_ACTIVE='yes' if active else 'no')
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        sock.listen(32)
        port = sock.getsockname()[1]
        args = [str(Path(sys.executable).parent / 'gunicorn'), '--workers', '1', '--worker-class', 'gthread',
                '--threads', '4', '--bind', f'fd://{sock.fileno()}', 'lab_app:create_app()']
        with http.daemon(args, env, lab, lab / 'mixed-gunicorn.log', (sock.fileno(),)) as proc:
            http.wait_ready(proc, lambda: http.transport(port, '', key)('GET', '/alerts/count')[0] == 200)
            yield port


def senders_state(cur):
    cur.execute("""SELECT resource, id, duplicate_count, last_receive_id, cardinality(history),
                   encode(sha256(array_send(history)), 'hex') FROM alerts
                    WHERE customer='east' AND resource IN ('mixed-zabbix', 'mixed-generic')""")
    state = {r[0].removeprefix('mixed-'): list(r[1:]) for r in cur.fetchall()}
    if set(state) != set(ROUTES):
        raise ValueError('Wrong count of sender parents')
    return state


def seed(lab, env, queries, rawsql, rows):
    keys = http.create_keys(lab, env)
    key = http.command([str(Path(sys.executable).parent / 'alertad'), 'key', '--force', '--username',
                        'bench@example.invalid', '--scope', 'write:webhooks', '--scope', 'read:alerts',
                        '--customer', 'east', '--duration', '10800'], dict(env, PYTHONPATH=str(lab / 'shipped')), lab)
    if not re.fullmatch(r'[A-Za-z0-9_-]{40}', key):
        raise ValueError('Sender key unavailable')
    keys['east'] = key
    rawsql(http.unique_fixture(rows))
    with server(lab, env, 'sample', ARMS[0], keys['admin']) as port:
        for route in ROUTES:
            sender_request(port, key, route, 0)
    rawsql(f"""UPDATE alerts SET history=ARRAY(
        SELECT ROW(md5('mixed-id-' || j), event, severity, status, value, md5('mixed-a-'||j)||md5('mixed-b-'||j),
                   'status', timestamp '2000-01-01' - j*interval '1 second', 'fixture', timeout)::history
          FROM generate_series(1,{DEPTH}) j ORDER BY j)
         WHERE resource IN ('mixed-zabbix','mixed-generic') AND customer='east';
         ALTER TABLE alerts SET (autovacuum_enabled=false, toast.autovacuum_enabled=false);
         VACUUM ANALYZE alerts;""")
    controls = {}
    with server(lab, env, 'sample', ARMS[0], keys['admin']) as port:
        if http.wire_request(port, '/alerts/history?page-size=1')[0] not in (401, 403):
            raise ValueError('Anonymous history access was accepted')
        for role in ROLES:
            query = f'SELECT json_build_array(resource, value, id) FROM ({queries[role]} LIMIT {SIZE}) p ORDER BY update_time DESC'
            expected = [tuple(json.loads(s)) for s in rawsql(query).splitlines()]
            status, body, _ = http.wire_request(port, f'/alerts/history?page-size={SIZE}', keys[role])
            if status != 200 or len(expected) != SIZE or any(r[0].startswith('mixed-') for r in expected):
                raise ValueError('Invalid fixed history window')
            http.validate_body(body, role, expected)
            controls[role] = {'bytes': len(body), 'sha256': sha256(body).hexdigest()}
    return keys, controls


def timeline(start, begin, end):
    return [round(1000 * (begin - start), 3), round(1000 * (end - begin), 3)]


def sample(port, keys, controls, cur, schedule, stagger, *, mode='mixed', audit=None, snapshot_probe=None):
    # Warm the authenticated paths first. The WAL interval then covers both desks and both senders.
    windows = {}
    for role in ROLES:
        status, body, _ = http.wire_request(port, f'/alerts/history?page-size={SIZE}', keys[role])
        if status != 200 or sha256(body).hexdigest() != controls[role]['sha256']:
            raise ValueError('History differed on an untouched clone')
        windows[role] = json.loads(body)['history']
    before = senders_state(cur)
    prewarm = {}
    for route in ROUTES:
        alert, _, _ = sender_request(port, keys['east'], route, 1)
        if alert['id'] != before[route][0] or senders_state(cur)[route][-1] != before[route][-1]:
            raise ValueError('Invalid warm sender parent')
        prewarm[route] = alert['lastReceiveId']
    if audit:
        cur.execute('SELECT pg_stat_statements_reset()')
    fence = scalar(cur, 'SELECT pg_current_wal_insert_lsn()')
    gate, stop = Event(), Event()
    start = perf_counter() + .150

    def duplicate_loop(route):
        gate.wait()
        sleep(max(0, start - perf_counter()))
        stamps = []
        receipts = {prewarm[route]}
        last = None
        while (mode == 'mixed_paced' and len(stamps) < schedule * 25) or (mode != 'mixed_paced' and not stop.is_set()):
            if mode == 'mixed_paced':
                due = start + (.5 + len(stamps)) / 25
                sleep(max(0, due - perf_counter()))
            alert, begin, end = sender_request(port, keys['east'], route, len(stamps) + 2)
            last = alert['lastReceiveId']
            if alert['id'] != before[route][0] or last in receipts:
                raise ValueError('Duplicate or mismatched sender receipt')
            receipts.add(last)
            stamps.append(timeline(start, begin, end))
        if not stamps:
            raise ValueError('Sender never overlapped this case')
        return stamps, last, receipts

    def history_loop(role, offset):
        gate.wait()
        samples = []
        for i in range(schedule):
            due = start + .100 + offset + i  # independent nominal 1 Hz per authenticated desk
            sleep(max(0, due - perf_counter()))
            begin = perf_counter()
            code, body, _ = http.wire_request(port, f'/alerts/history?page-size={SIZE}', keys[role])
            end = perf_counter()
            if code != 200 or sha256(body).hexdigest() != controls[role]['sha256']:
                actual = json.loads(body)
                if code != 200:
                    message = re.sub(r'[A-Za-z0-9_-]{32,}', '[redacted]', str(actual.get('message','')))[:180]
                    raise ValueError(f'{role} HTTP {code}: {message}')
                got = actual['history']
                for pos,(a,b) in enumerate(zip(windows[role],got)):
                    if a != b:
                        changed = sorted(k for k in a.keys() | b.keys() if a.get(k) != b.get(k))
                        raise ValueError(f'{role}: row {pos}, {a["resource"]} vs {b["resource"]}, changed fields {changed}')
                raise ValueError(f'{role}: expected/actual {SIZE}/{len(got)} rows, different envelope or bytes')
            samples.append([round(1000 * (due - start), 3), *timeline(start, begin, end)])
        return samples

    with ThreadPoolExecutor(5 if snapshot_probe else 4) as jobs:
        pin = jobs.submit(snapshot_probe, start, gate, schedule) if snapshot_probe else None
        writers = {route: jobs.submit(duplicate_loop, route) for route in ROUTES if mode != 'desk_only'}
        readers = {role: jobs.submit(history_loop, role, int(role == stagger) * .250) for role in ROLES if mode != 'sender_only'}
        try:
            gate.set()
            reads = {role: f.result() for role, f in readers.items()}
            if audit:
                sleep(max(0, start + schedule - perf_counter()))
        finally:
            stop.set()
        outcomes = {route: f.result() for route, f in writers.items()}
        probes = pin.result() if pin else []
    wall_ms = round((perf_counter() - start) * 1000, 3)
    end = scalar(cur, 'SELECT pg_current_wal_insert_lsn()')
    wal = scalar(cur, 'SELECT pg_wal_lsn_diff(%s,%s)::bigint', (end, fence))
    inventory = audit(cur, fence, end) if audit else {}
    state = senders_state(cur)
    samples = {}
    if not outcomes and any(state[r][1] != 1 or state[r][-1] != before[r][-1] for r in ROUTES):
        raise ValueError('Desk-only traffic changed its sender fixtures')
    all_ids = set()
    last_finish = 0
    for route, (stamps, last, ids) in outcomes.items():
        parent, count, receipt, depth, digest = state[route]
        if (count != len(stamps)+1 or parent != before[route][0] or receipt != last or depth != DEPTH
                or digest != before[route][-1] or all_ids.intersection(ids)):
            raise ValueError(f'{route} durable evidence mismatch')
        all_ids.update(ids)
        last_finish = max(last_finish, sum(stamps[-1]))
        samples[route] = stamps
    overlap = {}
    for role, records in reads.items():
        overlap[role] = {}
        for route, stamps in samples.items():
            n = sum(any(s < begin + elapsed and s + d > begin for s, d in stamps)
                    for _, begin, elapsed in records)
            overlap[role][route] = n
            if mode == 'mixed' and n != len(records):
                raise ValueError(f'{mode}: {role} desk read had no in-flight {route} request')
    accepted = sum(map(len, samples.values()))
    return {'desk': reads, 'sender': samples, 'overlap': overlap, 'snapshot_controls': probes, 'wal': wal, 'accepted': accepted,
            'elapsed_ms': wall_ms if audit else round(last_finish, 3),
            'accepted_per_second': round(1000*accepted/(wall_ms if audit else last_finish), 3),
            'mixed_wal_per_receipt': round(wal/accepted, 2) if accepted else None, **inventory}


def clone(cur, name, template):
    cur.execute(sql.SQL('CREATE DATABASE {} TEMPLATE {} STRATEGY FILE_COPY').format(sql.Identifier(name), sql.Identifier(template)))


def run(lab, product, rows, smoke):
    digest, queries, _ = prepare(lab, product, False)
    with (lab / 'conf.py').open('a') as conf:
        conf.write(f'CUSTOMER_VIEWS = True\nFASTPATH_POOL_SIZE = 4\nFASTPATH_INBOUND_PROFILES = {PROFILE!r}\n')
    migration = (lab / 'projected/alerta/sql/indexed_history.sql').read_text()
    phases = []
    with http.cluster(lab) as (env, rawsql, version):
        keys, controls = seed(lab, env, queries, rawsql, rows)
        with closing(connect(lab, 'postgres')) as admin, admin.cursor() as ddl:
            clone(ddl, 'migrated', 'sample')
            args = [str(Path(os.environ['FASTPATH_PG_BINDIR']) / 'psql'),
                    '-XAtq', '-v', 'ON_ERROR_STOP=1', '-d', 'migrated']
            http.command(args, env, lab, input=migration)
            orders = list(permutations(ARMS))
            if smoke:
                orders = [ARMS]
            for n, order in enumerate(orders):
                for arm in order:
                    clone(ddl, 'active', 'sample' if arm == 'flat_unindexed' else 'migrated')
                    try:
                        with closing(connect(lab, 'active')) as monitor, monitor.cursor() as cur:
                            cur.execute('CHECKPOINT')
                            cur.execute("""SELECT c.relname,pg_relation_size(c.oid) FROM pg_index i JOIN pg_class c
                              ON i.indexrelid=c.oid WHERE i.indrelid='alerts'::regclass AND i.indisvalid
                               AND c.relname LIKE 'fastpath_history_peak_100_v1_%' ORDER BY 1""")
                            sizes = dict(cur.fetchall())
                            if len(sizes) != (0 if arm == 'flat_unindexed' else 2):
                                raise ValueError('Unexpected optional index state')
                            with server(lab, env, 'active', arm, keys['admin']) as port:
                                record = sample(port, keys, controls, cur, 2 if smoke else 8, ROLES[n % 2])
                            if scalar(cur, 'SELECT count(*) FROM alerts') != rows + 2:
                                raise ValueError('Unexpected inserted or missing alert')
                            phases.append(dict(order=n, arm=arm, index_bytes=sizes, **record))
                    finally:
                        ddl.execute('DROP DATABASE active')
    return {'product': product, 'harness': http.resolve_commit('HEAD'), 'wheel_sha256': digest, 'postgres': version,
            'fixture_rows': rows, 'sender_parents': 2, 'sender_depth': DEPTH, 'page_size': SIZE,
            'controls': controls, 'phases': phases, 'sender_positions_ms': ['start', 'duration'],
            'desk_positions_ms': ['due', 'start', 'duration'], 'metric_timer_batch_size': 1,
            'gunicorn_workers': 1, 'threads': 4, 'native_pool': 4, 'outbound_targets': 0}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    parser.add_argument('--product', required=True)
    parser.add_argument('--rows', type=int, choices=(1000,100000), required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='fp-mixed-') as folder:
        print(json.dumps(run(Path(folder), http.resolve_commit(args.product), args.rows, args.rows == 1000), separators=(',', ':')))
