"""Verify the saved legacy list/count comparison and print matched HTTP medians."""

import argparse
from collections import Counter, defaultdict
import gzip
from itertools import product
import json
from pathlib import Path
from statistics import median


def audit(path):
    with gzip.open(path, 'rt', encoding='utf-8') as stream:
        data = json.load(stream)
    if 'phase_seconds' in data:
        return audit_mixed(data)
    if data['rows'] != 100000 or data['updates_per_dirty_arm'] != 7692:
        raise ValueError('Expected the full 100,000-alert experiment')
    layouts = ('baseline', 'counts', 'recent', 'both')
    states = ('vacuumed', 'recent_writes')
    methods = (False, True)
    want = Counter(product(layouts, states, methods, (1, 2)))
    seen = Counter()
    timings = defaultdict(list)
    responses = {}
    for arm in data['runs']:
        key = (arm['layout'], arm['state'], arm['paired'])
        seen[(*key, arm['rep'])] += 1
        digests = arm['response_sha256']
        if len(digests) != 14 or set(arm['samples']) != set(digests):
            raise ValueError(f'Expected seven scopes on two routes in {key}')
        if responses.setdefault(arm['state'], digests) != digests:
            raise ValueError(f'Public response changed between variants in {key}')
        for route, values in arm['samples'].items():
            if len(values) != 5 or min(values) <= 0:
                raise ValueError(f'Invalid timings for {key} {route}')
            timings[(*key, route)].extend(values)
    if seen != want:
        raise ValueError('Incomplete, duplicated or unexpected trial arms')
    for role, before in data['wide']['control'].items():
        after = data['wide']['candidate'][role]
        for field in ('digest', 'marginal_rows', 'has_null', 'combinations'):
            if before[field] != after[field]:
                raise ValueError(f'Imported {role} differs on {field}')
        if role == 'admin' and (before['combinations'], before['marginal_rows']) != (36035, 380):
            raise ValueError('Expected the full imported label distribution')
    calls = sum(map(len, timings.values()))
    print(f"{data['postgres']} | {calls:,} HTTP requests | control {data['commits']['control']} | candidate {data['commits']['candidate']}")
    for state, route in product(states, sorted(next(iter(responses.values())))):
        comparisons = []
        for layout in layouts:
            pair = [median(timings[layout, state, method, route]) for method in methods]
            comparisons.append(f'{layout} {pair[0]:.2f}/{pair[1]:.2f}')
        print(f"{state} {route} | " + ' | '.join(comparisons))


def audit_mixed(data):
    expected = Counter(product((96, 160), (False, True), (0, 2), (False, True), (1, 2)))
    seen = Counter()
    totals = Counter()
    if (data['rows'], data['phase_seconds'], data['native_slots_each']) != (100000, 24, 4):
        raise ValueError('Unexpected mixed workload')
    for run in data['runs']:
        spec = tuple(run[k] for k in ('rate', 'both_indexes', 'parallel_workers_allowed', 'paired', 'rep'))
        seen[spec] += 1
        if len(run['lanes']) != 8 or run['verified_sender_parents'] != 4:
            raise ValueError(f'Incomplete workload {spec}')
        if run['lanes']['ack_readback']['completed'] != run['verified_ack']:
            raise ValueError(f'ACK reconciliation failed in {spec}')
        if not run['pg_counts'] or any(p['inner_pairs'] != run['paired'] for p in run['pg_counts']):
            raise ValueError(f'Unexpected live counts statement in {spec}')
        if max(p[0] for p in run['pg_sessions']) > data['processes'] * data['native_slots_each']:
            raise ValueError(f'Connection budget exceeded in {spec}')
        for name, lane in run['lanes'].items():
            if lane['completed'] + lane['missed'] != lane['offered'] or len(lane['samples']) != lane['completed']:
                raise ValueError(f'Unaccounted offers in {spec} {name}')
            for key in ('offered', 'completed', 'missed'):
                totals[key] += lane[key]
            if name == 'ack_readback' or name.startswith('sender_'):
                totals['acks' if name == 'ack_readback' else 'duplicates'] += lane['completed']
        p95 = [run['lanes'][key]['offer_to_result_ms']['p95'] for key in ('east_queue', 'west_queue', 'ack_readback')]
        print(f'{spec} | p95 ms east list {p95[0]:.1f}, west list {p95[1]:.1f}, confirmed ACK {p95[2]:.1f}')
    if seen != expected:
        raise ValueError('Incomplete, duplicated or unexpected mixed arms')
    print('Mixed totals | ' + ', '.join(f'{k}={v:,}' for k, v in totals.items()))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('samples', nargs='+', type=Path)
    for sample in parser.parse_args().samples:
        audit(sample)
