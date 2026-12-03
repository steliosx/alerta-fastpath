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
from tempfile import TemporaryDirectory
import time
from urllib.parse import urlencode

from ha_capacity import add_lab_options, check_tenant, prepare_lab, switch, wait_pair, wait_replay
from ha_sender_burst import PROFILE
from ha_page_diagnostics import StatsTimeline, add_socket, initial_rows, reconcile_both
from ha_topology import ROOT, SITES, USER, VOTERS, Topology, http, until
from pool_matrix import row_id


APP = '8a3dc6ee93218a8cb7a207516fdb227d637d58c6'
ROWS = 12000
PAGE = '/alerts?' + urlencode({'page-size': 10, 'sort-by': 'lastReceiveTime', 'to-date': '2026-01-01T00:00:00Z'})


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


class PageLab(Topology):
    def run(self, stack, name, argv, env=None):
        if name in ('haproxy-a', 'haproxy-b'):
            add_socket(Path(argv[argv.index('-f') + 1]), self.root / f'ha-{name[-1]}.sock')
        # Install instrumentation inside the ephemeral app wrapper, before the first worker starts.
        if name == 'a-app1':
            with (self.root / 'conf.py').open('a') as config:
                config.write("\nBASE_URL = 'https://desk.invalid'\nFASTPATH_PAIRED_COUNTS = False\n"
                             "FASTPATH_CONSISTENT_FIRST_PAGE = os.environ.get('LAB_PAGE_OPTION') == 'coherent'\n")
            with (self.root / 'lab_app.py').open('a') as wrapper:
                wrapper.write('''
base_factory = create_app
def create_app():
    from flask import g, has_request_context
    from alerta.database.backends.postgres.base import Backend
    app = base_factory()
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
        response.headers['X-Lab-Page-Statements'] = ','.join(getattr(g, 'page_statements', []))
        return response
    return app
''')
        if name in {site + '-' + slot for site in SITES for slot in ('app1', 'app2')}:
            enabled = name.endswith('app' + str(self.args.coherent_slot))
            env = dict(env, LAB_PAGE_OPTION='coherent' if enabled else 'split')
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
    body = json.loads(raw)
    if response.status != 200 or body['status'] != 'ok' or not app:
        raise RuntimeError(f'Full page failed with {response.status} at {app}')
    rows = body['alerts']
    if (len(rows) != 10 or any(r['customer'] != customer for r in rows)
            or [r['id'] for r in rows] != truth['ids'] or [r['text'] for r in rows] != truth['texts']
            or body['total'] != truth['total'] or body['severityCounts'] != truth['severity']
            or body['statusCounts'] != truth['status']):
        raise RuntimeError(f'Full page differs from the independently observed {customer} database rows')
    return {'app': app, 'ms': round(ms, 3), 'statements': statements, 'digest': digest(body), 'bytes': len(raw)}


def measure(lab, leader, phase, truths):
    def one_site(site):
        rows = []
        for repeat in range(13):
            for customer in (('west', 'east') if repeat % 2 == 0 else ('east', 'west')):
                paths = ('ingress', 'app1', 'app2') if repeat % 2 == 0 else ('app2', 'app1', 'ingress')
                for path in paths:
                    # Two successive ingress requests exercise both round-robin slots.
                    for _ in range(2 if path == 'ingress' else 1):
                        began = (time.monotonic() - lab.page_stats.origin) * 1000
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
                        rows.append(dict(sample, start_ms=round(began, 3),
                                         finish_ms=round((time.monotonic() - lab.page_stats.origin) * 1000, 3),
                                         phase=phase, writer=leader, site=site, path=path,
                                         customer=customer, option='coherent' if enabled else 'split', round=repeat))
        return rows
    # Exercise the two physical routes independently and preserve their individual samples.
    with ThreadPoolExecutor(2) as team:
        return [sample for site_rows in team.map(one_site, SITES) for sample in site_rows]


def run(directory, args):
    lab = PageLab(directory, args, application_root=source(directory), inbound_profile=PROFILE)
    report = dict(application=APP, harness=subprocess.check_output(['git','-C',ROOT,'rev-parse','HEAD'], text=True).strip(),
                  rtt_ms=args.rtt_ms, coherent_slot=args.coherent_slot, rows=ROWS, phases=[], switches=[])
    with ExitStack() as stack:
        report['calibration'] = lab.start_cluster(stack)
        lab.page_stats = stack.enter_context(StatsTimeline(lab))
        mark = lab.page_stats.snapshot
        key = lab.start_apps(stack, 'native', ROWS)
        lab.sql('a', "UPDATE alerts SET customer='east' WHERE substring(resource FROM 6)::int > 1900 AND substring(resource FROM 6)::int % 100 = 0")
        lab.sql('a', 'CREATE INDEX desk_count ON alerts(customer,status,severity) INCLUDE(last_receive_time)')
        lab.sql('a', 'CREATE INDEX desk_order ON alerts(last_receive_time DESC,id)')
        lab.sql('a', 'VACUUM ANALYZE alerts')
        report['postgres'] = lab.sql('a', 'SHOW server_version')[0][0]
        report['initial_fence'] = wait_replay(lab, 'a')
        baseline = initial_rows(lab, row_id)
        attempted = []
        for index, leader in enumerate(('a', 'b', 'a')):
            mark(f'phase-{index}-start')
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
            mark(f'phase-{index}-before-pages')
            samples = measure(lab, leader, index, truths)
            mark(f'phase-{index}-after-pages')
            for tenant in truths:
                if len({s['digest'] for s in samples if s['customer'] == tenant}) != 1:
                    raise RuntimeError('Full HTTP fields changed between query or placement options')
            report['phases'].append(dict(writer=leader, timeline=timeline, fence=fence, truths=truths, samples=samples))
            if index < 2:
                following = 'b' if leader == 'a' else 'a'
                mark(f'switch-{index}-before')
                cut, attempts = switch(lab, leader, following, key, 1+index*800, time.monotonic())
                mark(f'switch-{index}-after')
                attempted.extend(attempts)
                after = wait_replay(lab, following)
                physical = reconcile_both(lab, baseline, attempted, row_id, USER, after)
                mark(f'switch-{index}-reconciled')
                report['switches'].append(dict(facts=cut, accepted=sum(a.accepted for a in attempts),
                                               confirmed=sum(a.confirmed for a in attempts), physical=physical))
        mark('end')
        report['haproxy'] = lab.page_stats.report()
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    add_lab_options(parser)
    parser.add_argument('--coherent-slot', type=int, choices=(1,2), required=True)
    args = parser.parse_args()
    prepare_lab(parser, args, need_pgbouncer=False)
    with TemporaryDirectory(prefix='fp-ha-pages-') as path:
        report = run(Path(path), args)
        print(json.dumps(report, separators=(',', ':')))
        if not all(s['physical']['valid'] for s in report['switches']):
            raise SystemExit('Physical ACK or untouched-control verification failed')
        if any('error' in s[site] for s in report['haproxy']['records'] for site in SITES):
            raise SystemExit('One or more read-only HAProxy observations were unavailable')
