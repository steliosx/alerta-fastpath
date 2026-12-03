"""Compare full Alerta first pages when the WAN carries HTTP or PostgreSQL traffic."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
import tarfile
import secrets
from uuid import uuid4
from tempfile import TemporaryDirectory
import time
from urllib.parse import urlencode

from ha_capacity import add_lab_options, check_tenant, prepare_lab, switch, wait_pair, wait_replay
from ha_sender_burst import PROFILE, pool_allocation
from ha_topology import ROOT, SITES, VOTERS, Topology, http, until
from pool_matrix import row_id


APP = '8a3dc6ee93218a8cb7a207516fdb227d637d58c6'
ROWS = 12000
PAGE = '/alerts?' + urlencode({'page-size': 10, 'sort-by': 'lastReceiveTime', 'to-date': '2026-01-01T00:00:00Z'})


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


class PageLab(Topology):
    def run(self, stack, name, argv, env=None):
        # Install instrumentation inside the ephemeral app wrapper, before the first worker starts.
        if name == 'a-app1':
            with (self.root / 'conf.py').open('a') as config:
                config.write("\nBASE_URL = 'https://desk.invalid'\nFASTPATH_PAIRED_COUNTS = False\n"
                             f"FASTPATH_ATOMIC_KEY_USAGE = {self.args.key_mode == 'atomic'!r}\n"
                             "FASTPATH_CONSISTENT_FIRST_PAGE = os.environ.get('LAB_PAGE_OPTION') == 'coherent'\n")
            with (self.root / 'lab_app.py').open('a') as wrapper:
                wrapper.write('''
base_factory = create_app
def create_app():
    from flask import g, has_request_context
    from alerta.database.backends.postgres.base import Backend
    from threading import Lock
    import psycopg2
    from flask import jsonify
    app = base_factory()
    real_connect = psycopg2.connect
    attempts = {'opened': 0}
    counter_lock = Lock()
    def counted(*args, **kwargs):
        connection = real_connect(*args, **kwargs)
        with counter_lock:
            attempts['opened'] += 1
        return connection
    psycopg2.connect = counted
    @app.get('/_lab_client_opens')
    def lab_client_opens():
        with counter_lock:
            return jsonify(opened=attempts['opened'])
    sql_logger = Backend._log
    def key_sql(db, cursor, sql, bindings):
        if has_request_context() and isinstance(sql, str):
            normalized = ' '.join(sql.split())
            for prefix, name in [('WITH matched AS MATERIALIZED', 'atomic'), ('SELECT * FROM keys WHERE', 'read'), ('UPDATE keys SET last_used_time=', 'account')]:
                if normalized.startswith(prefix):
                    g.key_steps = [*getattr(g, 'key_steps', []), name]
                    break
        return sql_logger(db, cursor, sql, bindings)
    Backend._log = key_sql
    previous = Backend._fetchall
    def observed(db, sql, *args, **kwargs):
        result = previous(db, sql, *args, **kwargs)
        if has_request_context():
            stmt = sql.lstrip()
            for prefix, tag in [('WITH first_page_counts AS', 'combined'), ('SELECT severity, status, GROUPING', 'counts'), ('SELECT id, resource, event, environment', 'list')]:
                if stmt.startswith(prefix):
                    g.page_statements = [*getattr(g, 'page_statements', []), tag]
                    break
        return result
    Backend._fetchall = observed
    @app.after_request
    def statement_count(response):
        response.headers['X-Lab-Key-Statements'] = ','.join(getattr(g, 'key_steps', []))
        response.headers['X-Lab-Page-Statements'] = ','.join(getattr(g, 'page_statements', []))
        return response
    return app
''')
        if name in {site + '-' + slot for site in SITES for slot in ('app1', 'app2')}:
            enabled = name.endswith('app' + str(self.args.coherent_slot))
            env = dict(env, LAB_PAGE_OPTION='coherent' if enabled else 'split')
            if self.args.pool == 'layered':
                env['LAB_POOL_SIZE'] = '1'
        super().run(stack, name, argv, env)


def source(directory):
    target = directory / 'application'
    target.mkdir()
    archive = directory / 'source.tar'
    with archive.open('wb') as stream:
        subprocess.run(['git', '-C', ROOT, 'archive', APP, 'alerta'], stdout=stream, check=True)
    with tarfile.open(archive) as stream:
        stream.extractall(target, filter='data')
    return target


def expected(lab, site, customer):
    records = lab.sql(site, '''SELECT id, text FROM alerts WHERE customer=%s
                         ORDER BY last_receive_time DESC LIMIT 10''', (customer,))
    counts = lab.sql(site, 'SELECT severity,status,count(*) FROM alerts WHERE customer=%s GROUP BY 1,2', (customer,))
    severity, status = Counter(), Counter()
    for sev, state, n in counts:
        severity[sev] += n
        status[state] += n
    return {'ids': [r[0] for r in records], 'texts': [r[1] for r in records], 'severity': dict(severity),
            'status': dict(status), 'total': sum(severity.values())}


def request(port, key, truth, customer, timeout):
    with closing(HTTPConnection('127.0.0.1', port, timeout=timeout)) as http_client:
        started = time.perf_counter()
        http_client.request('GET', PAGE, headers={'Authorization': 'Key ' + key})
        response = http_client.getresponse()
        raw = response.read()
        ms = (time.perf_counter() - started) * 1000
        app = response.getheader('X-Fastpath-App')
        statements = response.getheader('X-Lab-Page-Statements')
        key_steps = response.getheader('X-Lab-Key-Statements')
    body = json.loads(raw)
    if response.status != 200 or body['status'] != 'ok' or not app:
        raise RuntimeError(f'Full page failed with {response.status} at {app}')
    rows = body['alerts']
    if (len(rows) != 10 or any(r['customer'] != customer for r in rows)
            or [r['id'] for r in rows] != truth['ids'] or [r['text'] for r in rows] != truth['texts']
            or body['total'] != truth['total'] or body['severityCounts'] != truth['severity']
            or body['statusCounts'] != truth['status']):
        raise RuntimeError(f'Full page differs from the independently observed {customer} database rows')
    return {'app': app, 'ms': round(ms, 3), 'statements': statements, 'digest': digest(body), 'bytes': len(raw), 'key_steps': key_steps}


def measure(lab, leader, phase, truths):
    def one_site(site):
        rows = []
        for repeat in range(13):
            for customer in (('west', 'east') if repeat % 2 == 0 else ('east', 'west')):
                paths = ('ingress', 'app1', 'app2') if repeat % 2 == 0 else ('app2', 'app1', 'ingress')
                for path in paths:
                    # Two successive ingress requests exercise both round-robin slots.
                    for _ in range(2 if path == 'ingress' else 1):
                        sample = request(lab.ports[site, 'desk' if path == 'ingress' else path],
                                         lab.sender_keys[customer], truths[customer], customer, lab.args.desk_timeout)
                        app = sample['app']
                        if path == 'ingress' and not app.startswith(leader + '-'):
                            raise RuntimeError('HAProxy routed a healthy page away from the writer site')
                        if path != 'ingress' and app != site + '-' + path:
                            raise RuntimeError('Direct application identity differs from the target')
                        enabled = app.endswith('app' + str(lab.args.coherent_slot))
                        if sample['statements'] != ('combined' if enabled else 'counts,list'):
                            raise RuntimeError(f'Unexpected SQL path for {app}: {sample["statements"]}')
                        wanted = 'atomic' if lab.args.key_mode == 'atomic' else 'read,account'
                        if sample['key_steps'] != wanted:
                            raise RuntimeError(f'Unexpected credential path: {sample["key_steps"]}')
                        rows.append(dict(sample, phase=phase, writer=leader, site=site, path=path,
                                         customer=customer, option='coherent' if enabled else 'split', round=repeat))
        return rows
    # Exercise the two physical routes independently and preserve their individual samples.
    with ThreadPoolExecutor(2) as team:
        return [sample for site_rows in team.map(one_site, SITES) for sample in site_rows]


def connection_counts(lab, leader):
    counts = {}
    for site in SITES:
        for slot in ('app1', 'app2'):
            status, body, identity = http(lab.ports[site,slot], 'GET', '/_lab_client_opens')
            if status != 200 or identity != site+'-'+slot or type(body.get('opened')) is not int:
                raise RuntimeError('Invalid worker client counter')
            counts[identity] = body['opened']
    sessions = lab.sql(leader, "SELECT count(*) FROM pg_stat_activity WHERE usename='fp_app' AND datname='fastpath'")[0][0]
    limit = lab.sql(leader, "SELECT rolconnlimit FROM pg_roles WHERE rolname='fp_app'")[0][0]
    if not 0 <= sessions <= limit == 4:
        raise RuntimeError('PostgreSQL application role exceeded the agreed connection budget')
    return {'clients': counts, 'postgres_sessions': sessions}


def usage(lab, site):
    return {tenant: lab.sql(site, 'SELECT count FROM keys WHERE key=%s', (key,))[0][0]
            for tenant, key in lab.sender_keys.items()}


def key_controls(lab, leader):
    key = secrets.token_hex(20)
    lab.sql(leader, 'INSERT INTO keys(id,key,"user",scopes,customer,expire_time,count) '
                    'SELECT %s,%s,"user",scopes,customer,expire_time,0 FROM keys WHERE key=%s',
            (str(uuid4()), key, lab.sender_keys['east']))
    results = []
    for state, wanted, expected_count in [('valid', 200, 2), ('expired', 401, 2),
                                           ('scope_removed', 403, 4), ('deleted', 401, None)]:
        if state == 'expired':
            lab.sql(leader, "UPDATE keys SET expire_time=timestamp '2000-01-01' WHERE key=%s", (key,))
        elif state == 'scope_removed':
            lab.sql(leader, "UPDATE keys SET expire_time=now()+interval '1 hour', scopes=ARRAY['read:heartbeats'] WHERE key=%s", (key,))
        elif state == 'deleted':
            lab.sql(leader, 'DELETE FROM keys WHERE key=%s', (key,))
        codes = []
        for site in SITES:
            code, body, _ = http(lab.ports[site,'desk'], 'GET', PAGE, auth='Key '+key, timeout=lab.args.desk_timeout)
            if code != wanted or (wanted == 200 and (not body['alerts'] or any(a['customer'] != 'east' for a in body['alerts']))):
                raise RuntimeError(f'Unexpected {state} credential outcome: HTTP {code}')
            codes.append(code)
        actual = lab.sql(leader, 'SELECT count FROM keys WHERE key=%s', (key,))
        if actual != ([] if expected_count is None else [(expected_count,)]):
            raise RuntimeError(f'Incorrect use count for {state} credential')
        results.append({'state':state, 'status':codes, 'uses':expected_count})
    return results


def run(directory, args):
    lab = PageLab(directory, args, application_root=source(directory), inbound_profile=PROFILE)
    report = dict(pool=args.pool, key_mode=args.key_mode, application=APP, harness=subprocess.check_output(['git','-C',ROOT,'rev-parse','HEAD'], text=True).strip(),
                  rtt_ms=args.rtt_ms, coherent_slot=args.coherent_slot, rows=ROWS, phases=[], switches=[])
    with ExitStack() as stack:
        report['calibration'] = lab.start_cluster(stack)
        key = lab.start_apps(stack, 'native' if args.pool == 'native' else 'pgbouncer', ROWS)
        if args.pool != 'native':
            report['allocations'], valid = pool_allocation(lab)
            if not valid:
                raise RuntimeError('Transaction pool exceeded the agreed server budget')
            report['pgbouncer'] = subprocess.check_output([args.pgbouncer, '--version'],text=True).splitlines()[0]
        lab.sql('a', "UPDATE alerts SET customer='east' WHERE substring(resource FROM 6)::int > 1900 AND substring(resource FROM 6)::int % 100 = 0")
        lab.sql('a', 'CREATE INDEX desk_count ON alerts(customer,status,severity) INCLUDE(last_receive_time)')
        lab.sql('a', 'CREATE INDEX desk_order ON alerts(last_receive_time DESC,id)')
        lab.sql('a', 'VACUUM ANALYZE alerts')
        report['postgres'] = lab.sql('a', 'SHOW server_version')[0][0]
        for index, leader in enumerate(('a', 'b', 'a')):
            timeline = wait_pair(lab, leader)
            if lab.voters() != list(VOTERS):
                raise RuntimeError('Wrong etcd membership')
            check_tenant(lab, key, row_id(ROWS), leader)
            for site in SITES:
                for slot in ('app1','app2'):
                    until(lambda: http(lab.ports[site,slot], 'GET', '/management/gtg')[0] == 200,
                          f'{site}-{slot} regained writer access', processes=lab.procs)
            lab.sql(leader, 'UPDATE alerts SET text=%s WHERE id IN (%s,%s)',
                    ('full page marker ' + str(index), row_id(ROWS), row_id(ROWS-1)))
            fence = wait_replay(lab, leader)
            truths = {tenant: expected(lab, leader, tenant) for tenant in ('west','east')}
            if sum(t['total'] for t in truths.values()) != ROWS or any(t['texts'][0] != 'full page marker '+str(index) for t in truths.values()):
                raise RuntimeError('Unexpected top-row fixture or tenant distribution')
            if any(expected(lab, site, tenant) != truth for site in SITES for tenant,truth in truths.items()):
                raise RuntimeError('Physical members disagree at the controlled replay fence')
            controls = key_controls(lab, leader)
            before = usage(lab, leader)
            connections_before = connection_counts(lab, leader)
            samples = measure(lab, leader, index, truths)
            connections_after = connection_counts(lab, leader)
            after = usage(lab, leader)
            delta = {tenant: after[tenant] - before[tenant] for tenant in before}
            if delta != dict(Counter(s['customer'] for s in samples)):
                raise RuntimeError(f'Durable API key counts differ from completed pages: {delta}')
            wait_replay(lab, leader)
            follower = 'b' if leader == 'a' else 'a'
            if after != usage(lab, follower):
                raise RuntimeError('Replica key counts differ after replay')
            for tenant in truths:
                if len({s['digest'] for s in samples if s['customer'] == tenant}) != 1:
                    raise RuntimeError('Full HTTP fields changed between query or placement options')
            report['phases'].append(dict(writer=leader, timeline=timeline, fence=fence, truths=truths, samples=samples, key_counts=delta, key_controls=controls,
                                            connections_before=connections_before, connections_after=connections_after))
            if index < 2:
                following = 'b' if leader == 'a' else 'a'
                cut, attempts = switch(lab, leader, following, key, 1+index*800, time.monotonic())
                report['switches'].append(dict(facts=cut, accepted=sum(a.accepted for a in attempts), confirmed=sum(a.confirmed for a in attempts)))
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    add_lab_options(parser)
    parser.add_argument('--coherent-slot', type=int, choices=(1,2), required=True)
    parser.add_argument('--pool', required=True, choices=('native','pgbouncer','layered'))
    parser.add_argument('--key-mode', required=True, choices=('ordinary','atomic'))
    args = parser.parse_args()
    prepare_lab(parser, args, need_pgbouncer=args.pool != 'native')
    with TemporaryDirectory(prefix='fp-ha-pages-') as path:
        print(json.dumps(run(Path(path), args), separators=(',', ':')))
