"""Matched, authenticated operator ACKs on private C.UTF-8 databases with the stock indexes."""
import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
from hashlib import sha256
from http.client import HTTPConnection
import json
import math
from pathlib import Path
import re
import shutil
from statistics import median
import subprocess
import sys
import tempfile
from time import perf_counter_ns
from types import SimpleNamespace

import psycopg2
from psycopg2.extras import Json

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ack_metadata_scale as scale
import sparse_id_trial as sparse
from bulk_worker import issue_key
from operator_shift import worker
from pool_matrix import ROOT, db_url, matrix, row_id

PRODUCT = '1e602402f877838d8a8f3d8476a30a3da9ea5532'
ARMS = ('legacy', 'skip', 'sparse')
CASES = ('eligible', 'fallback')
BACKEND = Path('alerta/database/backends/postgres/base.py')
ACTOR = 'bench@example.invalid'
NOTE = 'Synthetic desk acknowledgement'
TIMEOUT = 600
COUNT_FIELDS = ('calls', 'rows', 'hits', 'reads', 'wal_bytes')
CONF = "CUSTOMER_VIEWS = True\nBASE_URL = 'https://desk-lab.invalid/'\n"


def captured(directory):
    script = Path(scale.__file__).resolve()
    return json.loads(subprocess.check_output([sys.executable, '-IB', script, '--capture', directory], text=True))


def sparse_source(product, destination):
    """Compare the SQL injected into one disposable export with the qualified #19 statement."""
    shutil.copytree(product, destination, symlinks=True)
    changed = destination / BACKEND
    old = 'NOT EXISTS (SELECT 1 FROM alerts WHERE id LIKE %(prefix)s AND id <> %(id)s)'
    new = old.replace('WHERE id LIKE', 'WHERE pg_catalog.length(id) > 36 AND pg_catalog.left(id, 36) = %(id)s AND id LIKE')
    source = changed.read_text()
    if source.count(old) != 1:
        raise ValueError('The reference prefix guard changed')
    changed.write_text(source.replace(old, f'CASE WHEN {sparse.PROOF} THEN {new} ELSE {old} END'))
    flat = captured(product)
    actual = captured(destination)
    converted = re.sub(r'%\((\w+)\)s', lambda m: scale.SLOTS[m[1]], actual['guard'])
    if converted != sparse.statements(flat)['catalog_guarded'] or any(actual[k] != flat[k] for k in ('attr_update', 'tag_update')):
        raise ValueError('Disposable SQL disagrees with the qualified sparse statement')


def schedule(rows, pairs, arm_names=ARMS):
    """Each matched comparison uses a fresh west alert. Move the first arm each round."""
    by_case = {case: [] for case in CASES}
    for j in range(2 * (pairs + 2)):
        # Clustered heap positions are deliberately spread across the seed.
        i = 1 + (j * 997) % rows
        by_case[CASES[j % 2]].append(i)
    if len({i for ids in by_case.values() for i in ids}) != 2 * (pairs + 2):
        raise ValueError('Insufficient distinct fixture IDs')
    visits = []
    for j in range(pairs + 2):
        for ci in ((0, 1) if j % 2 == 0 else (1, 0)):
            case = CASES[ci]
            start = (j + ci) % len(arm_names)
            visits.append((case, by_case[case][j], arm_names[start:] + arm_names[:start], j >= 2))
    return by_case, visits


def db_connect(lab, env, name):
    return psycopg2.connect(db_url(name, lab), user=env['PGUSER'], password=env['PGPASSWORD'],
                            options='-c statement_timeout=60s -c lock_timeout=3s')


def installed_indexes(cursor):
    cursor.execute("SELECT indexname,indexdef FROM pg_indexes WHERE schemaname='public' AND tablename='alerts' ORDER BY 1")
    return dict(cursor.fetchall())


def seed(cur, rows, groups):
    # Build the synthetic heap once. Preserve the shipped DDL and index set.
    cur.execute("""INSERT INTO alerts(id,resource,event,customer,environment,severity,correlate,status,service,
                "group",value,text,tags,attributes,origin,type,create_time,timeout,duplicate_count,
                repeat,previous_severity,trend_indication,receive_time,last_receive_id,last_receive_time,update_time,history)
        SELECT id, 'node-'||i, 'Capacity', CASE WHEN i%%2=0 THEN 'east' ELSE 'west' END, 'Production',
               'major','{}','open',ARRAY['Monitoring'],'desk','1','desk sample','{}','{}','lab','exceptionAlert',
               t,86400,0,false,'normal','noChange',t,id,t,t,
               ARRAY(SELECT ROW(id,'Capacity','major','open','1','prior event','new',t-j*interval '1 minute',
                              'seed',86400)::history FROM generate_series(1,CASE WHEN i%%13=0 THEN 6 ELSE 1 END) j)
          FROM (SELECT i, md5('pool-'||i)::uuid::text AS id, timestamp '2025-01-01'+i*interval '1 second' AS t
                FROM generate_series(1,%s) i) x""", (rows,))
    for case, numbers in groups.items():
        cur.execute("""UPDATE alerts SET customer='west', tags=%s, attributes=%s WHERE id=ANY(%s)""",
                    (['desk'] if case == 'eligible' else ['desk', 'zone'], Json({'routing': {'enabled': True}}),
                     [row_id(i) for i in numbers]))
    # Ten legacy-length IDs are included in the stated fixture size. Their IDs
    # have independent prefixes; each desk action targets one canonical row.
    untouched = [i for i in range(rows, 0, -1) if all(i not in ids for ids in groups.values())][:10]
    cur.execute("UPDATE alerts SET id=id||'-old' WHERE id=ANY(%s)", ([row_id(i) for i in untouched],))
    cur.execute('ALTER TABLE alerts SET (autovacuum_enabled=false, toast.autovacuum_enabled=false)')
    cur.execute('VACUUM ANALYZE alerts')


def bucket(query):
    sql = ' '.join(query.lower().split())
    if 'pg_stat_statements' in sql:
        return None
    if re.match(r'update alerts set tags\s*=', sql):
        return 'metadata_tag_write'
    if re.match(r'update alerts set attributes\s*=', sql):
        return 'metadata_attribute_write'
    if sql.startswith('select ') and 'from alerts where id=' in sql and 'customer is not distinct from' in sql:
        return 'metadata_guard'
    if sql.startswith('update alerts set ') and 'history=' in sql:
        return 'action_history_write'
    if sql.startswith('select ') and 'unnest(history' in sql:
        return 'history_read'
    if sql.startswith('select ') and re.search(r'\bfrom alerts\b', sql):
        return 'other_alert_read'
    return None


def stats(cur):
    cur.execute("""SELECT query,calls,rows,shared_blks_hit,shared_blks_read,wal_bytes
                 FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())""")
    result = defaultdict(Counter)
    for query, *counters in cur.fetchall():
        group = bucket(query)
        if group:
            result[group].update({field: int(n) for field, n in zip(COUNT_FIELDS, counters)})
    return result


def changes(before, after):
    return {name: dict(totals - before.get(name, Counter())) for name, totals in after.items()
            if totals['calls'] > before.get(name, Counter())['calls']}


def unaffected_digest(cur, targets):
    cur.execute("""SELECT count(*), md5(string_agg(md5(row_to_json(a)::text), '' ORDER BY id))
                   FROM alerts a WHERE NOT(id=ANY(%s))""", (targets,))
    return cur.fetchone()


def target(cur, ident):
    cur.execute('SELECT row_to_json(a) FROM alerts a WHERE id=%s', (ident,))
    return cur.fetchone()[0]


def verify(before, after):
    if (before['customer'], before['status'], after['customer'], after['status']) != ('west', 'open', 'west', 'ack'):
        raise AssertionError('Incorrect site scope or ACK state')
    if set(before['tags']) != set(after['tags']) or before['attributes'] != after['attributes']:
        raise AssertionError('An ACK changed the tag set or attributes')
    mutable = {'status', 'history', 'timeout', 'update_time', 'tags'}
    if {k:v for k, v in before.items() if k not in mutable} != {k:v for k, v in after.items() if k not in mutable}:
        raise AssertionError('An ACK changed an unrelated alert field')
    h, *rest = after['history']
    expected = (before['id'], before['event'], 'ack', 'ack', ACTOR, NOTE, TIMEOUT)
    if tuple(h[k] for k in ('id', 'event', 'status', 'type', 'user', 'text', 'timeout')) != expected or rest != before['history']:
        raise AssertionError('Unexpected history actor, note, timeout, membership or extra entry')
    if (h['update_time'], h['severity'], h['value'], after['timeout']) != (
            after['update_time'], before['severity'], before['value'], before['timeout']):
        raise AssertionError('History timestamp, severity, value, or original alert timeout differs')


def put(port, key, ident, *, authenticated=True):
    url = '/alert/' + ident + '/action'
    headers = {'Content-Type':'application/json', 'Accept-Encoding':'identity'}
    if authenticated:
        headers['Authorization'] = 'Key ' + key
    body = json.dumps({'action':'ack', 'text':NOTE, 'timeout':TIMEOUT}).encode()
    connection = HTTPConnection('127.0.0.1', port, timeout=30)
    try:
        start = perf_counter_ns()
        connection.request('PUT', url, body=body, headers=headers)
        response = connection.getresponse()
        result = response.read(65537)
        elapsed = (perf_counter_ns() - start) / 1_000_000
        if len(result) > 65536 or response.getheader('Content-Encoding', 'identity') != 'identity':
            raise AssertionError('Invalid ACK response size or encoding')
        return response.status, result, elapsed
    finally:
        connection.close()


def probes(cur, source, variant):
    raw = captured(source)
    args = dict(id=row_id(1), prefix=row_id(1) + '%', like_id=row_id(1) + '%', customer='west',
                tags=['desk'], attrs=Json({'routing':{'enabled':True}}))
    # Actual production fetch and write SQL. UPDATE plans run inside rolled-back
    # transactions after all HTTP samples and unaffected-row verification.
    result = {}
    for name in ('guard', 'tag_update', 'attr_update'):
        cur.execute('BEGIN')
        try:
            cur.execute('EXPLAIN (ANALYZE,BUFFERS,WAL,TIMING OFF,FORMAT JSON) '+raw[name], args)
            data = cur.fetchall()
            root = data[0][0][0]['Plan']
            result[name] = {**scale.plan_facts(data), 'wal_bytes':root.get('WAL Bytes', 0),
                            'planner_observation':'guard unused with switch disabled' if name == 'guard' and variant == 'legacy' else 'probe'}
        finally:
            cur.execute('ROLLBACK')
    return result


def run(lab, env, bootstrap_key, cmd, sql, product, head, rows, pairs, include_sparse):
    if subprocess.check_output(['git', '-C', str(ROOT), 'diff', '--name-only', product, head, '--', 'alerta'], text=True).strip():
        raise ValueError('The benchmark branch must have identical application sources to #15')
    arms = ARMS if include_sparse else ARMS[:2]
    groups, visits = schedule(rows, pairs, arms)
    ids = [row_id(i) for values in groups.values() for i in values]
    src = lab / 'baseline'
    if include_sparse:
        sparse_source(src, lab / 'sparse-src')
    sql('seed', "ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl', '-D', lab / 'pg', '-l', lab / 'pg.log', '-w', 'restart')
    template = 'ack_template'
    cmd('createdb', '--template=template0', '--encoding=UTF8', *scale.COLLATIONS['libc-c-utf8'], template)
    setup = dict(env, DATABASE_URL=db_url(template, lab), PYTHONPATH=str(src))
    west = issue_key(lab, setup, ACTOR, ('read:alerts', 'write:alerts'), customer='west')
    with closing(db_connect(lab, env, template)) as dbc:
        dbc.autocommit = True
        with dbc.cursor() as cur:
            cur.execute('CREATE EXTENSION pg_stat_statements')
            cur.execute('SELECT datlocprovider,datcollate FROM pg_database WHERE datname=current_database()')
            locale = cur.fetchone()
            if locale != ('c', 'C.UTF-8'):
                raise AssertionError(f'Expected the stock libc C.UTF-8 comparison, found {locale}')
            indexes = installed_indexes(cur)
            if set(indexes) != {'alerts_pkey', 'env_res_evt_cust_key'}:
                raise AssertionError(f'The shipped alerts index set changed: {sorted(indexes)}')
            seed(cur, rows, groups)
            if installed_indexes(cur) != indexes:
                raise AssertionError('Seeder introduced a non-stock index')
            original = unaffected_digest(cur, ids)
            cur.execute("SELECT count(*) FROM alerts WHERE customer='east'")
            foreign = cur.fetchone()[0]
            if original[0] != rows - len(ids) or foreign < rows // 3:
                raise AssertionError('Incorrect total or tenant population')
    for arm in arms:
        cmd('createdb', '-T', template, arm)
    sources = {arm:lab / 'sparse-src' if arm == 'sparse' else src for arm in arms}
    indices = {}
    results = {k:{arm:[] for arm in arms} for k in CASES}
    plan = {}
    with ExitStack() as stack:
        cursors = {}
        ports = {}
        for arm in arms:
            conn = stack.enter_context(closing(db_connect(lab, env, arm)))
            conn.autocommit = True
            cur = cursors[arm] = stack.enter_context(conn.cursor())
            if arm == 'sparse':
                cur.execute(sparse.INDEX)
                cur.execute('ANALYZE alerts')
            indices[arm] = installed_indexes(cur)
            if set(indices[arm]) != set(indexes) | ({'lab_id_continuation'} if arm == 'sparse' else set()):
                raise AssertionError('Unexpected index set in a measured arm')
            options = CONF + 'FASTPATH_SKIP_UNCHANGED_ACTION_METADATA = ' + str(arm != 'legacy') + '\n'
            proc = worker(lab, env, sources[arm], west, 'api-' + arm, options, database=arm)
            ports[arm] = stack.enter_context(proc)
            if put(ports[arm], west, ids[0], authenticated=False)[0] not in (401, 403):
                raise AssertionError('Anonymous ACK must be denied')
        sql('seed', 'CHECKPOINT')
        expected_body = None
        for case, number, order, measured in visits:
            ident = row_id(number)
            for arm in order:
                cur = cursors[arm]
                old = target(cur, ident)
                before = stats(cur)
                cur.execute('SELECT pg_current_wal_insert_lsn()')
                start = cur.fetchone()[0]
                code, body, ms = put(ports[arm], west, ident)
                cur.execute('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)::bigint', (start,))
                wal = cur.fetchone()[0]
                delta = changes(before, stats(cur))
                if code != 200 or json.loads(body) != {'status':'ok'} or (expected_body is not None and body != expected_body):
                    raise AssertionError(f'Invalid HTTP ACK response for {arm}/{case}, HTTP {code}')
                expected_body = body
                verify(old, target(cur, ident))
                guard = delta.get('metadata_guard', {}).get('calls', 0)
                tag = delta.get('metadata_tag_write', {}).get('calls', 0)
                attrs = delta.get('metadata_attribute_write', {}).get('calls', 0)
                if delta.get('action_history_write', {}).get('calls', 0) != 1:
                    raise AssertionError(f'Expected a single history-producing UPDATE: {delta}')
                if arm != 'legacy' and case == 'eligible':
                    if guard <= 0 or tag or attrs:
                        raise AssertionError(f'Eligible ACK did not use the metadata guard exclusively: {delta}')
                elif guard or tag <= 0 or attrs <= 0:
                    raise AssertionError(f'Fallback did not issue the original writes: {delta}')
                if measured:
                    results[case][arm].append({'fixture_number':number, 'elapsed_ms':round(ms, 4),
                                               'wal_bytes':wal, 'statements':delta})
        for arm in arms:
            cur = cursors[arm]
            if unaffected_digest(cur, ids) != original:
                raise AssertionError(f'{arm} modified a non-target alert')
            plan[arm] = probes(cur, sources[arm], arm)
    summary = {}
    for case, treatments in results.items():
        summary[case] = {}
        for arm, samples in treatments.items():
            ranked = sorted(s['elapsed_ms'] for s in samples)
            summary[case][arm] = {'median_ms':median(ranked), 'p95_ms':ranked[math.ceil(.95*len(ranked))-1] if len(ranked) >= 20 else None,
                                'mean_wal_bytes':sum(s['wal_bytes'] for s in samples)/len(samples)}
    return dict(schema=1, product=product, benchmark=head, collation=locale[1], postgres=cmd('postgres', '--version'),
                rows=rows, non_target_digest=original[1], untouched_rows=original[0], untouched_east=foreign,
                measured_pairs=pairs, untimed_warmup_per_case=2, api_threads=4, api_pool_slots=4, seed_indexes=indexes,
                arm_indexes=indices, body_sha256=sha256(expected_body).hexdigest(), summary=summary, results=results,
                probes=plan, method='Matched warm loopback HTTP with one scoped operator, one active client, and real native pooled APIs. '
                  'Distinct west alerts for each operation, one or two tags, rotated arm order. Raw intervals end after transfer. '
                  'pg_stat_statements supplies actual PostgreSQL calls and buffers. Independent bounded probes run after timing. '
                  'The guard is opt-in; eligible built-in handlers only. All other metadata paths fall back.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    parser.add_argument('--rows', type=int, choices=(1000, 100000), default=100000)
    parser.add_argument('--pairs', type=int, choices=(3, 24, 48), default=24)
    parser.add_argument('--include-sparse', action='store_true', help='Also exercise the guarded #19 SQL in a disposable export')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='fp-ack100-') as directory:
        result = matrix(Path(directory), SimpleNamespace(rows=1), baseline=PRODUCT,
                      experiment=lambda *args2:run(*args2, rows=args.rows, pairs=args.pairs, include_sparse=args.include_sparse))
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
