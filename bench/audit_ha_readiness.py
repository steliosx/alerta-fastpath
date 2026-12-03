"""Recompute per-cluster healthy desk latencies and promotion recovery from saved HA trials."""

import argparse
from collections import Counter
import gzip
import json
from math import ceil
from pathlib import Path
import re
from statistics import median


SITES = ('a', 'b')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_report(path):
    opener = gzip.open if path.suffix == '.gz' else open
    with opener(path, 'rt', encoding='utf-8') as stream:
        return json.load(stream)


def at_site(row, site):
    return row['confirmed'] and all((row[field] or '').startswith(site + '-')
                                    for field in ('put_app', 'get_app'))


def quantile_95(values):
    return sorted(values)[ceil(len(values) * .95) - 1]


def check_fence(fence, records, attempts):
    require(re.fullmatch(r'[0-9A-F]+/[0-9A-F]+', fence), 'missing replay fence')
    require(set(records) == set(SITES) and records['a'] == records['b'], 'members disagree')
    result = records['a']
    require(result['attempted'] == len(attempts), 'attempt count differs from ledger')
    require(result['accepted'] == sum(r['accepted'] for r in attempts), 'accepted count differs')
    require(result['confirmed'] == sum(r['confirmed'] for r in attempts), 'confirmation count differs')
    require(not result['invalid_ids'] and not result['accepted_lost_ids'], 'invalid or lost ACK')
    ids = [r['id'] for r in attempts]
    require(len(set(ids)) == len(ids), 'reused desk ID')
    uncertain = result['uncertain_applied_ids'] + result['uncertain_untouched_ids']
    require(Counter(uncertain) == Counter(r['id'] for r in attempts if not r['accepted']),
            'uncertain IDs differ from unsuccessful replies')
    return result


def summarize_arm(report, arm):
    require(arm['verdict'] == 'PASS' and arm['untouched_other_tenant'], 'correctness verdict failed')
    require(arm['initial_voters'] == arm['final_voters'] == ['a', 'b', 'c'], 'wrong voters')
    require(arm['configured_app_backend_budget'] == arm['role_connection_limit'] == 4, 'budget changed')
    require([phase['leader'] for phase in arm['steady']] == ['a', 'b', 'a'], 'incorrect steady phases')
    require([(s['from'], s['to']) for s in arm['switchovers']] == [('a', 'b'), ('b', 'a')],
            'incorrect promotion sequence')
    backend_max = {}
    for site in SITES:
        writer = [r for r in arm['observations'] if r['site'] == site and r.get('in_recovery') is False]
        require(any(w['state'] == 'streaming' and w['sync'] == 'async' and w['behind_bytes'] is not None
                    for r in writer for w in r.get('wal', [])), f'missing async streaming writer {site}')
        backend_max[site] = max(r['app_backends'] for r in writer)
        require(backend_max[site] == arm['observed_writer'][site]['max_observed_app_backends'] <= 4,
                f'writer {site} budget mismatch')

    latencies = {'local': [], 'remote': []}
    probes = {'direct_app': [], 'writer_site_ingress': [], 'remote_ingress': []}
    promotions = []
    attempts = []
    timeline = int(arm['initial_timeline'], 16)
    n = report['samples_per_desk']
    for i, phase in enumerate(arm['steady']):
        rows = phase['samples']
        require(phase['correct_route'] and Counter(r['desk'] for r in rows) == {'a': n, 'b': n},
                'steady sample count or route failed')
        for row in rows:
            require(row['accepted'] and row['put_status'] == row['get_status'] == 200
                    and at_site(row, phase['leader']), 'incomplete healthy desk ACK')
            label = 'local' if row['desk'] == phase['leader'] else 'remote'
            latencies[label].append(row['total_ms'])
        for label in probes:
            samples = phase['http_probe_ms'][label]
            require(len(samples) == 3 and min(samples) >= 0, 'invalid HTTP calibration samples')
            probes[label].extend(samples)
        attempts.extend(rows)
        if i == 2:
            break
        switch = arm['switchovers'][i]
        require(switch['patroni_http'] in (200, 202) and int(switch['timeline_after'], 16) > timeline,
                'Patroni promotion failed')
        timeline = int(switch['timeline_after'], 16)
        cuts = switch['samples']
        first = {}
        for site in SITES:
            hits = [r['sent_ms'] + r['total_ms'] for r in cuts if r['desk'] == site and at_site(r, switch['to'])]
            require(hits, f'desk {site} never confirmed on promoted site')
            first[site] = round(min(hits) - switch['requested_ms'], 3)
        require(first == switch['first_confirmed_from_new_primary_ms'], 'first restored ACK differs')
        promotions.append(first)
        attempts.extend(cuts)
        check_fence(switch['replay_fence_lsn'], switch['recovery'], attempts)

    final = check_fence(arm['final_fence_lsn'], arm['final_recovery'], attempts)
    return {
        'pool': arm['arm'], 'postgres': arm['postgres'], 'steady_ms': {
            label: dict(n=len(values), p50=round(median(values), 3), p95=quantile_95(values))
            for label, values in latencies.items()},
        'path_get_median_ms': {key: round(median(values), 3) for key, values in probes.items()},
        'first_confirmed_by_desk_ms': promotions, 'max_app_backends': backend_max,
        'attempted': final['attempted'], 'accepted': final['accepted'], 'confirmed': final['confirmed'],
        'uncertain_applied': len(final['uncertain_applied_ids']),
        'uncertain_untouched': len(final['uncertain_untouched_ids'])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('reports', type=Path, nargs='+', help='JSON or .json.gz from one environment')
    args = parser.parse_args()
    reference = None
    for path in args.reports:
        report = read_report(path)
        fixed = {key: report[key] for key in ('source', 'fixture_sha256', 'versions', 'samples_per_desk',
                 'injected_rtt_ms', 'app_check_ms', 'role_check_ms', 'desk_http_timeout_seconds', 'app_readiness_path')}
        versions = {arm['postgres'] for arm in report['arms']}
        require(len(versions) == 1, 'pool arms have different database versions')
        fixed['postgres'] = versions.pop()
        require(reference is None or reference == fixed, 'compared reports have different sources or controls')
        reference = fixed
        require(not report['worktree_modified'] and report['app_readiness_path'] == '/management/gtg',
                'unexpected source or app readiness path')
        require(report['app_probe'] in ('close', 'keep-alive') and report['samples_per_desk'] >= 20,
                'unsupported probe mode or too few paired desk samples for p95')
        require(Counter(a['arm'] for a in report['arms']) == {'native': 1, 'pgbouncer': 1}, 'missing pool arm')
        print(json.dumps({'file': path.name, 'source': report['source'], 'probe': report['app_probe'],
                          'arms': [summarize_arm(report, arm) for arm in report['arms']]}))


if __name__ == '__main__':
    main()
