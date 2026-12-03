"""Measure unchanged duplicate history on matched disposable Fastpath/PostgreSQL servers."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from http.client import HTTPConnection
import json
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
import tempfile
from time import monotonic, perf_counter_ns, sleep
from types import SimpleNamespace
from typing import NamedTuple

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
from essential_receivers import PROFILE
from operator_shift import checked, worker
from pool_matrix import ROOT, command, db_url, matrix

BASE = 'f2caa7c2f9246040aea1c8f18960d3165227f2b6'
BACKEND = 'alerta/database/backends/postgres/base.py'
ARMS = ('baseline', 'candidate')
DEPTHS = (1, 100)
ROUTES = ('generic', 'zabbix')
CASES = [(r, d) for r in ROUTES for d in DEPTHS]
VALUE_PROFILE = {**PROFILE['veeam'], 'fields': {**PROFILE['veeam']['fields'], 'value': 'counter'}}
PROFILES = {**PROFILE, 'changing': VALUE_PROFILE}
CONF = (f"BASE_URL = 'https://dedup-lab.invalid/'\nFASTPATH_INBOUND_PROFILES = {PROFILES!r}\n"
        "CUSTOMER_VIEWS = True\nHISTORY_ON_VALUE_CHANGE = True\n")
LIMITS = (-1, 0, 1, 5, 100, 120)
ENTRY = """ROW(md5(j::text),'Test','major','open', j::text, md5('body' || j::text),
                  'status', timestamp '2026-01-01', 'lab', 600)::history"""
SHAPES = ('NULL::history[]', 'ARRAY[]::history[]', 'ARRAY[NULL::history]', 'ARRAY[NULL::history, NULL::history]',
          'ARRAY[{entry}]', 'array_fill({entry}, ARRAY[6], ARRAY[-2])',
          'array_fill({entry}, ARRAY[2], ARRAY[5])', 'array_fill({entry}, ARRAY[2,3], ARRAY[1,1])',
          'array_fill({entry}, ARRAY[2,3], ARRAY[-1,4])', 'array_fill({entry}, ARRAY[101])')


def capture(source):
    """Capture the assignment that Backend.dedup_alert actually sends, without a DB."""
    sys.path.insert(0, str(source))
    from flask import Flask
    import alerta
    from alerta.database.backends.postgres import Backend
    if Path(alerta.__file__).resolve().parent != source / 'alerta':
        raise RuntimeError('Unexpected application provenance')
    app = Flask('dedup-history')
    backend = Backend()
    backend._updateone = lambda query, bindings, returning: query
    captured = {}
    for limit in LIMITS:
        app.config['HISTORY_LIMIT'] = limit
        with app.app_context():
            forms = {}
            for name, value in [('unchanged', None), ('added', object())]:
                query = backend.dedup_alert(SimpleNamespace(customer='east', update_time=None), value)
                before, sep, after = query.partition('history=')
                if not sep or 'UPDATE alerts' not in before:
                    raise ValueError('Could not isolate the UPDATE OF history assignment')
                forms[name] = after.split('WHERE environment=', 1)[0].strip()
            captured[str(limit)] = forms
    return captured


def expressions(lab):
    return {arm: json.loads(subprocess.check_output([sys.executable, '-IB', __file__, '--capture',
                str(lab / arm)], text=True)) for arm in ARMS}


def connect(db, lab, env):
    return psycopg2.connect(db_url(db, lab), user=env['PGUSER'], password=env['PGPASSWORD'],
                            options='-c statement_timeout=12s -c lock_timeout=6s')


def shape_checks(connection, forms):
    entry = ENTRY.replace('j::text', "'1'")
    with connection.cursor() as cur:
        cur.execute('CREATE TEMP TABLE shapes(source text,history history[])')
        for i, shape in enumerate(SHAPES):
            cur.execute('INSERT INTO shapes VALUES (%s, ' + shape.format(entry=entry) + ')', (str(i),))
        for limit in LIMITS:
            forms_at_limit = [forms[a][str(limit)] for a in ARMS]
            old, new = (v['unchanged'].replace('%(history)s', 'NULL') for v in forms_at_limit)
            cur.execute(f'SELECT count(*) FROM shapes WHERE array_send({old}) IS DISTINCT FROM array_send({new})')
            if cur.fetchone() != (0,):
                raise AssertionError(f'Array shape or binary history changed at limit {limit}')
            if forms_at_limit[0]['added'] != forms_at_limit[1]['added']:
                raise AssertionError('An explicit history change took a different assignment')
        cur.execute('DROP TABLE shapes')
    return {'stored_shapes': len(SHAPES), 'limits': list(LIMITS), 'checks': len(SHAPES)*len(LIMITS)}


def contention(lab, env, forms):
    """Wait behind a conflicting UPDATE. Old short history must not replace the updated, longer value."""
    with closing(connect('seed', lab, env)) as owner, closing(connect('seed', lab, env)) as waiter:
        owner.autocommit = True
        waiter.autocommit = True
        with owner.cursor() as oc, waiter.cursor() as wc:
            oc.execute('CREATE TABLE lab_history_lock(history history[])')
            oc.execute('INSERT INTO lab_history_lock VALUES (ARRAY[NULL::history])')
            holder = f'ARRAY(SELECT {ENTRY} FROM generate_series(1,12) j ORDER BY j)'
            oc.execute('CREATE TABLE lab_history_lock_expected AS SELECT ('+holder+')[1:5] AS history')
            oc.execute('BEGIN')
            oc.execute('UPDATE lab_history_lock SET history=' + holder)
            expression = forms['candidate']['5']['unchanged'].replace('%(history)s', 'NULL')
            with ThreadPoolExecutor(1) as pool:
                pending = pool.submit(wc.execute, f'UPDATE lab_history_lock SET history={expression}')
                try:
                    deadline = monotonic() + 3
                    while monotonic() < deadline:
                        oc.execute('SELECT pg_stat_clear_snapshot()')
                        oc.execute('SELECT wait_event_type FROM pg_stat_activity WHERE pid=%s', (waiter.get_backend_pid(),))
                        if oc.fetchone() == ('Lock',):
                            break
                        sleep(.015)
                    else:
                        raise AssertionError('Could not confirm the second writer waited for the row')
                finally:
                    oc.execute('COMMIT')
                pending.result(timeout=8)
            oc.execute('SELECT array_send(a.history) = array_send(b.history) FROM lab_history_lock a, lab_history_lock_expected b')
            if oc.fetchone() != (True,):
                raise AssertionError('Waiter did not trim the latest writer-visible row')
            oc.execute('DROP TABLE lab_history_lock, lab_history_lock_expected')
    return True


def route_packet(route, depth, n):
    resource = f'dedup-{route}-{depth}'
    if route == 'generic':
        return '/webhooks/generic/veeam', {'object': {'name': resource}, 'alarm': 'Backup', 'state': 'Error'}
    return '/webhooks/zabbix', {'host': resource, 'trigger_id': '7', 'event_id': str(100+n),
                                 'event_value': 1, 'event_nseverity': 5}


def seeded_history(depth):
    # Event/status/value from the real ingress preserve its duplicate classification.
    # Distinct fixed synthetic fields exercise the normal compression policy at both depths.
    return f"""ARRAY(SELECT ROW(md5('entry-' || j), event, severity, status, value,
           md5('msg-' || j) || md5('second-' || j), 'status', timestamp '2026-01-01' - j*interval '1 second',
           'bench', timeout)::history FROM generate_series(1,{depth}) j ORDER BY j)"""


def prepare(lab, env, key, cmd, sql, *, clone_names=ARMS):
    tenant = command([str(Path(sys.executable).parent / 'alertad'), 'key', '--force', '--username',
                      'bench@example.invalid', '--scope', 'write:webhooks', '--scope', 'read:alerts',
                      '--customer', 'east', '--duration', '3600'],
                     dict(env, DATABASE_URL=db_url('seed', lab), PYTHONPATH=str(lab / 'baseline')), lab)
    if not re.fullmatch(r'[A-Za-z0-9_-]{40}', tenant):
        raise ValueError('Could not create the disposable tenant key')
    with worker(lab, env, lab / 'baseline', key, 'dedup-setup', CONF, database='seed') as port:
        for route, depth in CASES:
            path, packet = route_packet(route, depth, 0)
            alert = checked(port, tenant, 'POST', path, packet)['alert']
            if alert['customer'] != 'east' or alert['duplicateCount'] != 0:
                raise AssertionError('Incorrect real-receiver seed')
    sql('seed', 'ALTER TABLE alerts SET (autovacuum_enabled=false, toast.autovacuum_enabled=false)')
    for route, depth in CASES:
        sql('seed', f"UPDATE alerts SET history={seeded_history(depth)} WHERE resource='dedup-{route}-{depth}'")
    sql('seed', 'VACUUM ANALYZE alerts')
    for name in clone_names:
        cmd('createdb', '-T', 'seed', name)
    return tenant


def wire(port, key, path, packet):
    body = json.dumps(packet).encode()
    headers = {'Content-Type': 'application/json', 'Accept-Encoding': 'identity', 'Authorization': 'Key ' + key}
    conn = HTTPConnection('127.0.0.1', port, timeout=15)
    try:
        start = perf_counter_ns()
        conn.request('POST', path, body=body, headers=headers)
        response = conn.getresponse()
        raw = response.read(2 * 1024 * 1024 + 1)
        ms = (perf_counter_ns() - start) / 1e6
        if response.status != 201 or len(raw) > 2 * 1024 * 1024 or response.getheader('Content-Encoding', 'identity') != 'identity':
            raise ValueError(f'Unexpected receiver reply {response.status}')
    finally:
        conn.close()
    parsed = json.loads(raw)
    if parsed['status'] != 'ok' or parsed['id'] != parsed['alert']['id']:
        raise AssertionError('Receiver did not confirm the alert')
    return parsed, ms, len(raw)


class StoredHistory(NamedTuple):
    duplicate_count: int
    receipt: str
    depth: int
    stored_bytes: int
    toast_id: int | None
    digest: str


def snapshot(cur, resource):
    cur.execute("""SELECT duplicate_count,last_receive_id,cardinality(history),pg_column_size(history),
                   pg_column_toast_chunk_id(history)::bigint,encode(sha256(array_send(history)),'hex')
                   FROM alerts WHERE resource=%s AND customer='east'""", (resource,))
    rows = cur.fetchall()
    if len(rows) != 1:
        raise AssertionError('Missing or ambiguous test alert')
    return StoredHistory(*rows[0])


def normalized(alert):
    # Both receiver implementations generate these fresh on each accepted HTTP request.
    return {k: v for k, v in alert.items() if k not in ('lastReceiveId', 'lastReceiveTime')}


def sample(cur, toast, port, key, route, depth, n):
    resource = f'dedup-{route}-{depth}'
    path, packet = route_packet(route, depth, n)
    old = snapshot(cur, resource)
    cur.execute('SELECT pg_current_wal_insert_lsn()')
    lsn = cur.fetchone()[0]
    reply, ms, size = wire(port, key, path, packet)
    cur.execute('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), %s)::bigint', (lsn,))
    wal = cur.fetchone()[0]
    new = snapshot(cur, resource)
    alert = reply['alert']
    if (new.duplicate_count != old.duplicate_count + 1 or new.receipt == old.receipt or new.receipt != alert['lastReceiveId'] or
            new.depth != depth or new.digest != old.digest or alert['duplicateCount'] != new.duplicate_count or
            len(alert['history']) != depth or not alert['repeat'] or alert['customer'] != 'east' or
            alert['resource'] != resource):
        raise AssertionError(f'Duplicate or history mismatch in {route}/{depth}')
    chunks = 0
    if new.toast_id is not None:
        cur.execute(f'SELECT count(*) FROM pg_toast.pg_toast_{toast:d} WHERE chunk_id=%s::oid', (new.toast_id,))
        chunks = cur.fetchone()[0]
        if chunks < 1:
            raise AssertionError('Unresolved external TOAST locator')
    return normalized(alert), dict(ms=round(ms, 4), http_bytes=size, wal_bytes=wal, history_bytes=new.stored_bytes,
                                   toast_chunks=chunks, toast_rewritten=old.toast_id != new.toast_id,
                                   history_sha256=new.digest)


def trigger_check(cur, port, key):
    cur.execute('CREATE TABLE lab_observed(same_history boolean)')
    cur.execute("""CREATE FUNCTION lab_observe() RETURNS trigger LANGUAGE plpgsql AS $body$
               BEGIN INSERT INTO lab_observed VALUES(array_send(OLD.history) IS NOT DISTINCT FROM array_send(NEW.history));
               RETURN NULL; END $body$""")
    cur.execute('CREATE TRIGGER lab_observe AFTER UPDATE OF history ON alerts FOR EACH ROW EXECUTE FUNCTION lab_observe()')
    path, packet = route_packet('zabbix', 100, 999)
    wire(port, key, path, packet)
    cur.execute('SELECT same_history FROM lab_observed')
    if cur.fetchall() != [(True,)]:
        raise AssertionError('Expected one UPDATE OF history trigger for this unchanged duplicate')

    # A real generic value change takes the original history-producing dedup path.
    resource = 'dedup-generic-100'
    cur.execute("CREATE TEMP TABLE before_event AS SELECT * FROM alerts WHERE resource=%s", (resource,))
    _, packet = route_packet('generic', 100, 0)
    reply, _, _ = wire(port, key, '/webhooks/generic/changing', {**packet, 'counter': 'changed'})
    cur.execute("""SELECT a.duplicate_count = b.duplicate_count + 1, cardinality(a.history),
                (a.history[1]).value, (a.history[1]).type, (a.history[1]).id = a.last_receive_id,
                array_send(a.history[2:100]) = array_send(b.history[1:99])
                FROM alerts a JOIN before_event b ON a.id=b.id""")
    if cur.fetchone() != (True, 100, 'changed', 'value', True, True) or len(reply['alert']['history']) != 100:
        raise AssertionError('A real value-change event was lost or the wrong history entries were retained')
    cur.execute('SELECT same_history, count(*) FROM lab_observed GROUP BY same_history ORDER BY same_history')
    if cur.fetchall() != [(False, 1), (True, 1)]:
        raise AssertionError('Unexpected UPDATE OF history trigger effects after a real value change')
    return {'unchanged_trigger': True, 'new_event_trigger': True, 'real_value_change_truncated_correctly': True}


def trial(lab, env, key, cmd, sql, baseline, source, pairs, reverse):
    changed = subprocess.check_output(['git', '-C', str(ROOT), 'diff', '--name-only', baseline, source, '--', 'alerta'], text=True).splitlines()
    if changed != [BACKEND]:
        raise ValueError('Only the PostgreSQL backend may differ between the application exports')
    forms = expressions(lab)
    with closing(connect('seed', lab, env)) as db:
        db.autocommit = True
        shapes = shape_checks(db, forms)
    concurrency = contention(lab, env, forms)
    tenant = prepare(lab, env, key, cmd, sql)
    results = {f'{r}/{d}': {arm: [] for arm in ARMS} for r, d in CASES}
    triggers = {}
    with ExitStack() as stack:
        ports = {}
        for arm in ARMS:
            process = worker(lab, env, lab / arm, key, 'trial-' + arm, CONF, database=arm)
            ports[arm] = stack.enter_context(process)
        cursors = {}
        toast = {}
        for arm in ARMS:
            db = stack.enter_context(closing(connect(arm, lab, env)))
            db.autocommit = True
            cur = stack.enter_context(db.cursor())
            cursors[arm] = cur
            cur.execute("SELECT 'alerts'::regclass::oid::bigint")
            toast[arm] = cur.fetchone()[0]
        sql('seed', 'CHECKPOINT')
        for n in range(pairs + 2):
            offset = n % len(CASES)
            for r, d in CASES[offset:] + CASES[:offset]:
                answers = []
                baseline_first = (n + CASES.index((r, d)) + int(reverse)) % 2 == 0
                for arm in (ARMS if baseline_first else ARMS[::-1]):
                    answer, observation = sample(cursors[arm], toast[arm], ports[arm], tenant, r, d, n + 1)
                    answers.append(answer)
                    if n >= 2:
                        results[f'{r}/{d}'][arm].append(observation)
                if answers[0] != answers[1]:
                    different = [k for k in set(answers[0]) | set(answers[1]) if answers[0].get(k) != answers[1].get(k)]
                    raise AssertionError(f'Receiver output differs in {r}/{d}: {different}')
        for arm in ARMS:
            triggers[arm] = trigger_check(cursors[arm], ports[arm], tenant)
    for arms in results.values():
        for arm, samples in list(arms.items()):
            arms[arm] = {'median_ms': median(s['ms'] for s in samples), 'wal_bytes': sum(s['wal_bytes'] for s in samples),
                       'toast_rewrites': sum(s['toast_rewritten'] for s in samples), 'samples': samples}
    return dict(schema=1, base=baseline, candidate=source, postgres=cmd('postgres', '--version'), python=sys.version.split()[0],
                pairs=pairs, reverse_arm_order=reverse, warmup=2, fixture_rows=1000, depths=DEPTHS, shapes=shapes, writer_lock_observed=concurrency,
                history_column_trigger=triggers, results=results, method='Two private clone databases, real tenant key, '
                    'two independent single Gunicorn workers, four threads each. One sequential raw HTTP client; '
                    'arm order alternates. WAL insertion LSN covers the entire authenticated request. '
                    'Each synthetic history is checked in binary in PostgreSQL; full alert response compared '
                    'except request-generated lastReceiveId and lastReceiveTime. Read current TOAST ID before and after.')


def main():
    if len(sys.argv) == 3 and sys.argv[1] == '--capture':
        print(json.dumps(capture(Path(sys.argv[2]).resolve())))
        return
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local', required=True, action='store_true')
    p.add_argument('--pairs', type=int, choices=(3, 12, 24), default=12)
    p.add_argument('--reverse', action='store_true', help='Reverse which arm goes first in every pair')
    args = p.parse_args()
    with tempfile.TemporaryDirectory(prefix='fp-dh-') as directory:
        result = matrix(Path(directory), SimpleNamespace(rows=1000), baseline=BASE,
                      experiment=lambda *call: trial(*call, pairs=args.pairs, reverse=args.reverse))
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
