"""Run an open-loop sender against an installed Fastpath wheel in a disposable, two-site HA lab."""
import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, closing
from hashlib import sha256
from http.client import HTTPConnection
import itertools
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

import psycopg2

from ha_capacity import add_lab_options, http_path_samples, prepare_lab, wait_pair, wait_replay
from ha_sender_burst import PATH, PROFILE
from ha_topology import ROOT, SITES, VOTERS, http, until
from installed_pilot_promotion import Pilot, SOURCE, WHEEL, assert_installed

N = 36
RATES_MS = {'quiet': 125, 'busy': 6}
# (max per HTTP request, maximum first-item fill wait in milliseconds)
POLICIES = {'single': (1, 0), 'short': (4, 24), 'long': (12, 96)}
AVAILABLE_POLICY = 'available'
AVAILABLE_CAP = 4
SLOTS = 2
BUDGET_MS = 250
EVENT = 'ScheduledFlush'


def request(lab, site, method, path, tenant, payload=None, minimal=False):
    port = lab.ports[site, 'desk']
    auth = 'Key ' + lab.sender_keys[tenant]
    headers = {'Authorization': auth, 'Content-Type': 'application/json'}
    if minimal:
        headers['Prefer'] = 'return=minimal'
    with closing(HTTPConnection('127.0.0.1', port, timeout=8)) as conn:
        conn.request(method, path, headers=headers, body=None if payload is None else json.dumps(payload))
        response = conn.getresponse()
        raw = response.read()
        result = json.loads(raw) if raw else {}
        return response.status, result, {
            'app': response.getheader('X-Fastpath-App'), 'wheel': response.getheader('X-Pilot-Wheel'),
            'prefix': response.getheader('X-Fastpath-Completed-Items'), 'prefer': response.getheader('Preference-Applied')}


def stamp(origin):
    return round((time.monotonic() - origin) * 1000, 3)


def sleep_to(origin, offset_ms):
    remaining = origin + offset_ms / 1000 - time.monotonic()
    if remaining > 0:
        time.sleep(remaining)


def digest(rows):
    return sha256(json.dumps(rows, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def key_counts(lab, site):
    result = {}
    for tenant, token in lab.sender_keys.items():
        row, = lab.sql(site, 'SELECT count FROM keys WHERE key=%s', (token,))
        result[tenant] = row[0]
    return result


def packet(prefix, i):
    value = f'{prefix}-g{i}'
    return dict(object=value, alarm=EVENT, level='error', receipt=value, sent=value)


def send(lab, site, prefix, origin, ids, ready, why):
    start = stamp(origin)
    payload = [packet(prefix, i) for i in ids]
    code, body, headers = request(lab, site, 'POST', PATH, 'west', payload, minimal=True)
    end = stamp(origin)
    returned = [body.get('id')] if len(ids) == 1 else body.get('ids', [])
    return dict(offered=ids, ready=ready, dispatch=start, finish=end, reason=why, http=code,
                response_ok=body.get('status') == 'ok', ids=returned, worker=headers['app'], wheel=headers['wheel'],
                prefix=headers['prefix'], preference=headers['prefer'], response_fields=sorted(body))


def urgent(lab, site, prefix, origin, every_ms, offsets=None):
    results = []
    if offsets is None:
        offsets = (every_ms / 2, (N // 2 + .5) * every_ms, (N - 1.5) * every_ms)
    for ordinal, offered in enumerate(offsets):
        sleep_to(origin, offered)
        start = stamp(origin)
        resource = f'{prefix}-z{ordinal}'
        payload = dict(host=resource, trigger_id=873, event_id=90000 + ordinal, event_value=1,
                       event_nseverity=5, text=resource)
        code, response, post = request(lab, site, 'POST', '/webhooks/zabbix', 'east', payload)
        post_end = stamp(origin)
        ident = response.get('id')
        read_code, detail, get = request(lab, site, 'GET', '/alert/' + str(ident), 'east')
        end = stamp(origin)
        a, b = response.get('alert', {}), detail.get('alert', {})
        correct = all(x.get('id') == ident and x.get('resource') == resource and x.get('severity') == 'critical'
                      and x.get('customer') == 'east' and x.get('event') == 'zabbix.trigger.873'
                      and x.get('attributes', {}).get('zabbixEventId') == str(90000 + ordinal)
                      and x.get('text') == resource for x in (a, b))
        results.append(dict(i=ordinal, due=offered, dispatch=start, post_end=post_end, finish=end, id=ident,
                            post=code, get=read_code, resource=resource, correct=correct,
                            workers=[post['app'], get['app']], wheels=[post['wheel'], get['wheel']]))
    return results


def schedule_available(lab, site, prefix, rate, offers=None, critical_due=None, origin=None):
    """Reserve a free HTTP slot now, coalescing only FIFO offers already waiting for a slot."""
    every = RATES_MS.get(rate)
    if offers is None:
        offers = [i * every for i in range(N)]
    if origin is None:
        origin = time.monotonic() + .08
    events, waiting, batches = [], [], []
    reservations = {}
    order = itertools.count()
    with ThreadPoolExecutor(SLOTS) as sender, ThreadPoolExecutor(1) as urgent_lane:
        urgent_job = urgent_lane.submit(urgent, lab, site, prefix, origin, every, critical_due)
        while len(events) < len(offers) or waiting or reservations:
            for job in tuple(reservations):
                if job.done():
                    ix = reservations.pop(job)
                    # No mutation retry. A transport exception propagates from this call.
                    batches[ix].update(job.result(), released_at=stamp(origin), release_sequence=next(order))
            while waiting and len(reservations) < SLOTS:
                ids = waiting[:AVAILABLE_CAP]
                del waiting[:len(ids)]
                reason = 'slot_released' if events[ids[0]]['reserved_at_arrival'] == SLOTS else 'immediate'
                ready = stamp(origin)
                ix = len(batches)
                batches.append(dict(submit_sequence=next(order)))
                job = sender.submit(send, lab, site, prefix, origin, ids, ready, reason)
                reservations[job] = ix
            if len(events) < len(offers):
                ix = len(events)
                due = offers[ix]
                until_offer = origin + due / 1000 - time.monotonic()
                if until_offer <= 0:
                    events.append(dict(i=ix, due=due, arrived=stamp(origin), offer_sequence=next(order),
                                       reserved_at_arrival=len(reservations)))
                    waiting.append(ix)
                    continue
            else:
                until_offer = None
            if reservations:
                # A slot release wakes the dispatcher immediately even when no further offers arrive.
                # The optional timeout is exclusively the next scheduled *arrival*, never a fill timer.
                wait(reservations, timeout=until_offer, return_when=FIRST_COMPLETED)
            elif until_offer is not None:
                sleep_to(origin, due)
        critical = urgent_job.result()
    return events, batches, critical


def schedule(lab, site, prefix, rate, policy, offers=None, critical_due=None, origin=None):
    if policy == AVAILABLE_POLICY:
        return schedule_available(lab, site, prefix, rate, offers, critical_due, origin)
    every = RATES_MS.get(rate)
    if offers is None:
        offers = [i * every for i in range(N)]
    size, deadline_ms = POLICIES['short' if policy == 'short4' else policy]
    slots = 4 if policy == 'short4' else SLOTS
    if origin is None:
        origin = time.monotonic() + .08
    events, pending, jobs = [], [], []
    with ThreadPoolExecutor(slots) as sender, ThreadPoolExecutor(1) as urgent_lane:
        urgent_future = urgent_lane.submit(urgent, lab, site, prefix, origin, every, critical_due)
        deadline = None

        def flush(why):
            nonlocal pending, deadline
            ready = stamp(origin)
            jobs.append(sender.submit(send, lab, site, prefix, origin, pending, ready, why))
            pending, deadline = [], None

        while len(events) < len(offers) or pending:
            next_due = offers[len(events)] if len(events) < len(offers) else float('inf')
            if pending and (deadline <= next_due or stamp(origin) >= deadline):
                sleep_to(origin, deadline)
                flush('timer')
                continue
            sleep_to(origin, next_due)
            arrival = stamp(origin)
            if not pending:
                deadline = arrival + deadline_ms
            pending.append(len(events))
            events.append(dict(i=len(events), due=next_due, arrived=arrival))
            if len(pending) == size:
                flush('size')
        batches = [job.result() for job in jobs]
        critical = urgent_future.result()
    return events, batches, critical


# A twelve-second busy period in the middle of a 32-second remote shift.
SUSTAINED = list(range(0, 10000, 125)) + list(range(10000, 22000, 6)) + list(range(22000, 32000, 125))
CRITICAL_DUE = [500 + i * 1000 for i in range(32)]


def stall_writer(lab, origin):
    # Exact disposable cluster endpoint; the session releases its own lock on failure.
    with closing(psycopg2.connect(host='127.0.0.1', port=lab.ports['a', 'pg'], dbname='fastpath',
                                  user='postgres', password=lab.secret['pg'], connect_timeout=2,
                                  options='-c lock_timeout=1500 -c idle_in_transaction_session_timeout=4000',
                                  application_name='synthetic-sender-writer-pause')) as conn:
        with conn.cursor() as cur:
            sleep_to(origin, 16000)
            cur.execute('LOCK TABLE alerts IN ACCESS EXCLUSIVE MODE')
            acquired = stamp(origin)
            time.sleep(1.2)
            conn.commit()
            return dict(acquired=acquired, released=stamp(origin))


def run_arm(lab, site, rate, policy):
    prefix = f'flush-{site}-{rate}-{policy}'
    previous = key_counts(lab, 'a')
    pause = None
    if rate == 'sustained':
        origin = time.monotonic() + .3
        with ThreadPoolExecutor(1) as control:
            gate = control.submit(stall_writer, lab, origin)
            events, batches, critical = schedule(lab, site, prefix, rate, policy, SUSTAINED, CRITICAL_DUE, origin)
            pause = gate.result()
        assert 16000 <= pause['acquired'] <= 17000 and 1199 <= pause['released'] - pause['acquired'] <= 2000
    else:
        events, batches, critical = schedule(lab, site, prefix, rate, policy)
    expected = len(SUSTAINED) + len(CRITICAL_DUE) if rate == 'sustained' else N + 3
    worker_names = {'a-app1', 'a-app2'}
    assert all(b['http'] == 201 and b['response_ok'] and len(b['offered']) == len(b['ids'])
               and all(isinstance(i, str) and i for i in b['ids']) and b['worker'] in worker_names
               and b['wheel'] == WHEEL for b in batches), 'wrong generic response, wheel or writer'
    for b in batches:
        if len(b['ids']) == 1:
            assert b['preference'] == 'return=minimal' and b['response_fields'] == ['id', 'status'] and b['prefix'] is None
        else:
            assert b['prefix'] == str(len(b['ids'])) and b['response_fields'] == ['ids', 'status']
    assert all(r['post'] == 201 and r['get'] == 200 and r['correct'] and set(r['workers']) <= worker_names
               and set(r['wheels']) == {WHEEL} for r in critical), 'urgent write or readback mismatch'
    all_ids = [ident for batch in batches for ident in batch['ids']] + [r['id'] for r in critical]
    assert len(set(all_ids)) == expected
    # Resolve every returned ID against both physical members after the leader WAL fence.
    fence = wait_replay(lab, 'a')
    query = """SELECT id, customer, resource, event, severity, environment, service, origin,
                      value, text, duplicate_count, last_receive_id, cardinality(history), attributes
                 FROM alerts WHERE resource LIKE %s ORDER BY resource"""
    actual = {s: lab.sql(s, query, (prefix + '-%',)) for s in SITES}
    assert actual['a'] == actual['b'] and len(actual['a']) == expected
    by_id = {r[0]: r for r in actual['a']}
    for batch in batches:
        for i, ident in zip(batch['offered'], batch['ids']):
            r = by_id[ident]
            p = packet(prefix, i)
            assert tuple(r[1:12]) == ('west', p['object'], EVENT, 'major', 'Production', ['BurstBench'],
                                      'mapper/sender', p['receipt'], p['sent'], 0, ident) and r[12] >= 1
    for z in critical:
        r = by_id[z['id']]
        assert (r[1:8] == ('east', z['resource'], 'zabbix.trigger.873', 'critical', 'Production', ['Zabbix'], 'Zabbix')
                and r[9] == z['resource'] and r[10:12] == (0,z['id']) and r[12] >= 1
                and r[13]['zabbixEventId'] == str(90000 + z['i']) and r[13]['zabbixTriggerId'] == '873')
    counts = {s: key_counts(lab, s) for s in SITES}
    delta = {t: counts['a'][t] - previous[t] for t in previous}
    assert counts['a'] == counts['b'] and delta == {'west': len(batches), 'east': 2 * len(critical)}
    foreign = {}
    for tenant, ident in [('west', critical[0]['id']), ('east', batches[0]['ids'][0])]:
        code, _, headers = request(lab, site, 'GET', '/alert/' + ident, tenant)
        assert code == 404 and headers['app'] in worker_names and headers['wheel'] == WHEEL
        foreign[tenant] = code
    return dict(pause=pause, foreign=foreign, site=site, rate=rate, policy=policy, events=events, batches=batches, urgent=critical,
                key_delta=delta, rows=actual['a'], sha256={s: digest(rows) for s, rows in actual.items()}, fence=fence)


def run(path, args):
    installed, files = assert_installed(args.wheel)
    lab = Pilot(path, args, application_root=installed, inbound_profile=PROFILE)
    with ExitStack() as stack:
        calibration = lab.start_cluster(stack)
        lab.start_apps(stack, 'native', 32)
        assert wait_pair(lab, 'a') == '00000001' and lab.voters() == list(VOTERS)
        for s in SITES:
            until(lambda: (http(lab.ports[s,'desk'],'GET','/_lab_ready')[2] or '').startswith('a-'),
                  'writer-site ingress', 30, lab.procs)
        http_cal = http_path_samples(lab, 'a')
        policies = POLICIES if args.policy_set == 'timed' else {
            'single': POLICIES['single'], 'short': POLICIES['short'], AVAILABLE_POLICY: (AVAILABLE_CAP, None)}
        arms = list(itertools.product(SITES, RATES_MS, policies))
        if args.policy_set == 'sustained':
            policies = {'short': POLICIES['short'], AVAILABLE_POLICY: (AVAILABLE_CAP, None)}
            arms = [('b', 'sustained', policy) for policy in policies]
        if args.policy_set == 'slots':
            policies = {'short': POLICIES['short'], 'short4': POLICIES['short']}
            arms = [('b', 'sustained', policy) for policy in policies]
        if args.order == 'reverse':
            arms.reverse()
        output = []
        for site, rate, policy in arms:
            print(f'working {site} {rate} {policy}', file=sys.stderr, flush=True)
            arm = run_arm(lab, site, rate, policy)
            output.append(arm)
            if args.partial:
                args.partial.write_text(json.dumps(output, separators=(',', ':')))
        assert wait_pair(lab, 'a') == '00000001' and lab.voters() == list(VOTERS)
        return dict(source=SOURCE, wheel=WHEEL, files=files, harness=subprocess.check_output(
            ['git','-C',ROOT,'rev-parse','HEAD'],text=True).strip(), order=args.order, pg=lab.sql('a','SHOW server_version')[0][0],
            rates=RATES_MS, policies=policies, slots=[2,4] if args.policy_set == 'slots' else SLOTS, events=len(SUSTAINED) if args.policy_set in ('slots','sustained') else N, budget_ms=BUDGET_MS,
            calibration=calibration, http_calibration=http_cal, arms=output)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    add_lab_options(parser)
    parser.add_argument('--wheel', type=Path, required=True)
    parser.add_argument('--policy-set', choices=('timed', 'available', 'sustained', 'slots'), default='timed')
    parser.add_argument('--partial', type=Path, help='Preserve each completed arm if another one fails')
    parser.add_argument('--order', choices=('forward', 'reverse'), required=True)
    args = parser.parse_args()
    prepare_lab(parser, args, need_pgbouncer=False)
    with TemporaryDirectory(prefix='fp-scheduled-sender-') as work:
        print(json.dumps(run(Path(work),args),separators=(',',':')))
