"""Verify mixed-traffic reports and summarize the independently timed trial arms."""
import argparse
from collections import defaultdict
import gzip
from itertools import permutations
import json
from math import ceil
from pathlib import Path
from statistics import median

ARMS = ('flat_unindexed', 'flat_indexed', 'indexed_read')


def distribution(values):
    s = sorted(values)
    return {'n': len(s), 'median': round(median(s), 3),
            'p95': round(s[ceil(len(s)*.95)-1], 3) if len(s) >= 20 else None,
            'p99': round(s[ceil(len(s)*.99)-1], 3) if len(s) >= 100 else None, 'max': round(s[-1], 3)}


def summarize(report):
    large = report['fixture_rows'] == 100000
    want_orders = list(permutations(ARMS)) if large else [ARMS]
    groups = defaultdict(list)
    for p in report['phases']:
        groups[p['order']].append(p)
    assert [tuple(p['arm'] for p in groups[n]) for n in sorted(groups)] == want_orders
    assert set(report['controls']) == {'admin', 'acme'} and report['page_size'] == 1000
    result = {}
    for arm in ARMS:
        phases = [p for p in report['phases'] if p['arm'] == arm]
        records = {'phase_count': len(phases), 'desk': {}, 'sender': {}}
        for role in ('admin', 'acme'):
            requests = [r for p in phases for r in p['desk'][role]]
            assert len(requests) == len(phases) * (8 if large else 2)
            assert all(begin + .5 >= due and duration > 0 for due, begin, duration in requests)
            records['desk'][role] = {'service_ms': distribution([dur for _, _, dur in requests]),
                                      'scheduled_to_finish_ms': distribution([start + dur - due for due, start, dur in requests])}
        for route in ('generic', 'zabbix'):
            requests = [r for p in phases for r in p['sender'][route]]
            assert all(begin >= 0 and duration > 0 for begin, duration in requests)
            records['sender'][route] = {'latency_ms': distribution([d for _, d in requests]),
                'accepted_per_second': round(1000 * len(requests)/sum(p['elapsed_ms'] for p in phases), 3)}
        for p in phases:
            assert p['accepted'] == sum(len(v) for v in p['sender'].values()) and p['wal'] > 0
            assert len(p['index_bytes']) == (0 if arm == 'flat_unindexed' else 2)
            # Cross-check real overlap for every asserted background source.
            for role in p['desk'].values():
                for _, t, d in role:
                    assert all(any(s < t+d and s+w > t for s,w in source) for source in p['sender'].values())
        total = sum(p['accepted'] for p in phases)
        records['accepted'] = total
        records['accepted_per_second'] = round(total * 1000 / sum(p['elapsed_ms'] for p in phases),3)
        records['wal_per_accepted'] = round(sum(p['wal'] for p in phases) / total, 2)
        records['phase_rates'] = [p['accepted_per_second'] for p in phases]
        records['phase_wal_per_accepted'] = [p['mixed_wal_per_receipt'] for p in phases]
        records['index_bytes'] = [sum(p['index_bytes'].values()) for p in phases]
        result[arm] = records
    return {'product': report['product'], 'harness': report['harness'], 'wheel_sha256': report['wheel_sha256'],
            'postgres': report['postgres'], 'fixture_rows': report['fixture_rows'], 'controls': report['controls'],
            'arms': result}


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('report', type=Path)
    args = p.parse_args()
    opener = gzip.open if args.report.suffix == '.gz' else open
    with opener(args.report, 'rt') as f:
        print(json.dumps(summarize(json.load(f)), indent=2))
