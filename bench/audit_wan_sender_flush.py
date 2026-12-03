"""Verify two-site sender evidence and derive event latency percentiles from raw timestamps."""
import argparse
from collections import Counter
import gzip
from hashlib import sha256
import itertools
import json
from math import ceil
from pathlib import Path
from statistics import median

WHEEL = '3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef'
SOURCE = 'bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c'
RATES = {'quiet': 125, 'busy': 6}
POLICIES = {'single': [1, 0], 'short': [4, 24], 'long': [12, 96]}
AVAILABLE = {'single': [1, 0], 'short': [4, 24], 'available': [4, None]}
N = 36
GENERIC_WORKERS = {'a-app1', 'a-app2'}


def require(test, reason):
    if not test:
        raise ValueError(reason)


def p95(values):
    return round(sorted(values)[ceil(.95 * len(values)) - 1], 2)


def metrics(values):
    return dict(p50=round(median(values), 2), p95=p95(values), maximum=round(max(values), 2))


def audit_reservations(events, batches):
    """Replay the sender's linearized FIFO offers, slot reservations and completions."""
    operations = [(e['offer_sequence'], 'offer', i) for i, e in enumerate(events)]
    operations += [(b['submit_sequence'], 'submit', i) for i, b in enumerate(batches)]
    operations += [(b['release_sequence'], 'release', i) for i, b in enumerate(batches)]
    operations.sort()
    require([seq for seq, _, _ in operations] == list(range(len(operations))), 'incomplete event order')
    active, waiting = set(), []
    for _, op, i in operations:
        if op == 'offer':
            require(not waiting or len(active) == 2, 'waited for another offer despite a free slot')
            require(events[i]['reserved_at_arrival'] == len(active), 'wrong reservation count at offer')
            waiting.append(i)
        elif op == 'submit':
            require(waiting and len(active) < 2, 'missing offer or free slot at dispatch')
            expected = waiting[:4]
            require(batches[i]['offered'] == expected, 'failed to drain pending FIFO up to four')
            reason = 'slot_released' if events[expected[0]]['reserved_at_arrival'] == 2 else 'immediate'
            require(batches[i]['reason'] == reason, 'wrong reason for slot dispatch')
            if reason == 'immediate':
                require(len(expected) == 1, 'held an uncongested event for batch fill')
            del waiting[:len(expected)]
            active.add(i)
        else:
            require(i in active and batches[i]['released_at'] + .02 >= batches[i]['finish'], 'premature release')
            active.remove(i)
    require(not active and not waiting, 'unresolved offer or slot')


def check_arm(arm, expected_due=None, critical_due=None):
    site, rate, policy = (arm[k] for k in ('site', 'rate', 'policy'))
    prefix = f'flush-{site}-{rate}-{policy}'
    def check(condition, msg):
        require(condition, (prefix, msg))

    if expected_due is None:
        every = RATES[rate]
        expected_due = [i * every for i in range(N)]
        critical_due = [(0.5, 18.5, 34.5)[i] * every for i in range(3)]
    n = len(expected_due)
    size, timer = (4, None) if policy == 'available' else POLICIES['short' if policy == 'short4' else policy]
    events, batches, urgent, db = (arm[k] for k in ('events', 'batches', 'urgent', 'rows'))
    if policy == 'available':
        audit_reservations(events, batches)
    check(len(events) == n and [x['i'] for x in events] == list(range(n)), 'source event ordinals')
    check([x['due'] for x in events] == expected_due, 'schedule')
    check([i for b in batches for i in b['offered']] == list(range(n)), 'all source ordinals dispatched in order')
    check(sum(len(b['ids']) for b in batches) == n, 'one HTTP ID for each offer')
    check(len(db) == n + len(critical_due) and len(urgent) == len(critical_due), 'durability or urgent count')
    rows = {r[0]: r for r in db}
    check(len(rows) == len(db), 'unique durable IDs')
    digest = sha256(json.dumps(db, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    check(arm['sha256'] == {'a': digest, 'b': digest} and arm['fence'], 'replay and physical digests')
    check(arm['key_delta'] == {'west': len(batches), 'east': 2 * len(urgent)} and arm['foreign'] == {'east': 404, 'west': 404},
          'key use and foreign reads')
    parts = {k: [] for k in ('jitter', 'fill', 'backlog', 'rest', 'total')}
    durations = []
    seen = set()
    batch_counts = Counter()
    for b in batches:
        ns = len(b['offered'])
        check(1 <= ns == len(b['ids']) <= size, 'request length')
        check(b['wheel'] == WHEEL and b['worker'] in GENERIC_WORKERS and b['response_ok'] and b['http'] == 201,
              'HTTP acceptance')
        if ns == 1:
            check(b['prefix'] is None and b['preference'] == 'return=minimal' and b['response_fields'] == ['id','status'],
                  'singleton evidence')
        else:
            check(b['prefix'] == str(ns) and b['response_fields'] == ['ids','status'], 'batch prefix and shape')
        batch_counts[ns] += 1
        if policy != 'available':
            check(b['reason'] == ('size' if ns == size else 'timer'), 'flush trigger')
        wait = b['ready'] - events[b['offered'][0]]['arrived']
        if b['reason'] == 'timer':
            check(wait + .05 >= timer, 'premature timer dispatch')
        durations.extend([(b['dispatch'], 1), (b['finish'], -1)])
        for i, ident in zip(b['offered'], b['ids']):
            e = events[i]
            r = rows[ident]
            token = f'{prefix}-g{i}'
            check(r[1:12] == ['west', token, 'ScheduledFlush', 'major', 'Production', ['BurstBench'], 'mapper/sender',
                               token, token, 0, ident] and r[12] >= 1 and ident not in seen, 'ordered generic fields')
            seen.add(ident)
            stamps = [e['due'], e['arrived'], b['ready'], b['dispatch'], b['finish']]
            check(all(x <= y + .02 for x, y in zip(stamps, stamps[1:])), 'noncausal timestamps')
            for k, v in zip(('jitter','fill','backlog','rest'),[y-x for x,y in zip(stamps,stamps[1:])]):
                parts[k].append(v)
            parts['total'].append(b['finish'] - e['due'])
    running = peak = 0
    for _, delta in sorted(durations):
        running += delta
        peak = max(peak, running)
        check(0 <= running <= (4 if policy == 'short4' else 2), 'generic dispatch concurrency')
    if policy == 'short4':
        check(peak == 4, 'four generic requests never simultaneously in flight')
    check(running == 0 and len(seen) == n, 'drain')
    urgent_latency, urgent_write, urgent_get = [], [], []
    overlapping_post = overlapping_roundtrip = 0
    for i, z in enumerate(urgent):
        r = rows[z['id']]
        check(z['post'] == 201 and z['get'] == 200 and z['correct'] and set(z['wheels']) == {WHEEL}
              and set(z['workers']) <= GENERIC_WORKERS and z['id'] not in seen, 'urgent request/readback')
        check(z['due'] == critical_due[i] and z['i'] == i, 'urgent schedule')
        check(r[1:8] == ['east', f'{prefix}-z{i}', 'zabbix.trigger.873', 'critical', 'Production', ['Zabbix'], 'Zabbix']
              and r[9] == f'{prefix}-z{i}' and r[10:12] == [0,z['id']] and r[12] >= 1
              and r[13]['zabbixEventId'] == str(90000 + i) and r[13]['zabbixTriggerId'] == '873', 'urgent fields')
        seen.add(z['id'])
        check(z['due'] <= z['dispatch'] <= z['post_end'] <= z['finish'], 'urgent timing')
        urgent_latency.append(z['finish']-z['due'])
        urgent_write.append(z['post_end']-z['dispatch'])
        urgent_get.append(z['finish']-z['post_end'])
        overlapping_post += any(b['dispatch'] < z['post_end'] and b['finish'] > z['dispatch'] for b in batches)
        overlapping_roundtrip += any(b['dispatch'] < z['finish'] and b['finish'] > z['dispatch'] for b in batches)
    check(len(seen) == len(db), 'unexpected durable rows')
    last_due = events[-1]['due']
    return dict(label=prefix, policy=policy, rate=rate, site=site, generic_latencies={k: metrics(v) for k,v in parts.items()},
                deadline_over_250=sum(v>250 for v in parts['total']), requests=len(batches), sizes=dict(batch_counts),
                unfinished_at_last_offer=sum(len(b['ids']) for b in batches if b['finish'] > last_due),
                generic_drain_ms=round(max(b['finish'] for b in batches)-last_due,2),
                urgent_readback_ms=[round(v,2) for v in urgent_latency], urgent_post_ms=[round(v,2) for v in urgent_write],
                urgent_get_ms=[round(v,2) for v in urgent_get], urgent_max=round(max(urgent_latency),2),
                urgent_posts_overlapping_generic=overlapping_post, urgent_roundtrips_overlapping_generic=overlapping_roundtrip,
                dispatched=len(seen)-len(urgent), accepted=len(events), dispatch_workers=dict(Counter(b['worker'] for b in batches)))


def check_run(data):
    require(data['source'] == SOURCE and data['wheel'] == WHEEL and data['files'] > 100, 'installed wheel')
    require(data['events'] == N and data['slots'] == 2 and data['rates'] == RATES and data['policies'] in (POLICIES, AVAILABLE)
            and data['budget_ms'] == 250, 'experiment design')
    cal = data['calibration']
    require(abs(cal['remote'] - cal['local'] - 50) <= 15, 'unexpected WAN calibration')
    arms = [check_arm(a) for a in data['arms']]
    order = list(itertools.product(('a','b'), RATES, data['policies']))
    if data['order']=='reverse':
        order.reverse()
    require([(a['site'],a['rate'],a['policy']) for a in arms]==order, 'schedule order')
    return dict(order=data['order'], arms=arms)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archives', nargs='+', type=Path)
    args = parser.parse_args()
    reports = []
    for archive in args.archives:
        with gzip.open(archive,'rt') as handle:
            reports.append(check_run(json.load(handle)))
    print(json.dumps(reports, indent=2))
