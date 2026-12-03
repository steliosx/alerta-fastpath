"""Check the result matrix and print comparable full-route, write, and small-fixture medians."""
import argparse
import gzip
import json
from collections import defaultdict
from pathlib import Path
from statistics import median


def read(path):
    with gzip.open(path, 'rt') as stream:
        return json.load(stream)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def number(values):
    return round(median(values), 2)


def summarize_full(report):
    rows = report['samples']
    groups = defaultdict(list)
    tracked = set()
    expected_roles = {
        'upstream/base', 'upstream/trgm', 'control/base', 'control/trgm',
        'candidate/sparse/off', 'candidate/sparse/on',
    }
    required_cases = {
        'hot-primary', 'latest-receipt', 'uppercase-input', 'stale-or-missing', 'stored-long-id',
        'stored-long-receipt', 'stored-upper-id', 'custom-prefix', 'same-parent-two-arms',
        'short-legacy-regex', 'foreign-primary-decoy', 'wrong-tenant', 'scoped-shared', 'admin-ambiguous',
        'ambiguous-equal-receipt', 'primary-precedence',
    }
    for row in rows:
        arm = '/'.join((row['arm'], row['layout']))
        if row['arm'] == 'candidate':
            arm += '/on' if row['enabled'] else '/off'
        groups[row['label'], arm].append(row)
        sender, writes = row['sender'], row['writes']
        require(row['population'][0] == 100015 and set(row['detail']) == required_cases, 'fixture coverage')
        require(all(len(test['ms']) == 5 for test in row['detail'].values()), 'incomplete timing group')
        require((sender['accepted'], sender['confirmed_current'], sender['stale_404']) == (64, 4, 4), 'sender effects')
        require(writes['rows'] == 1204, 'write set size')
        tracked.add(writes['ids_sha256'])
    labels = set(report['full_body_digests'])
    require(len(tracked) == 1 and len(labels) == 2 and len(rows) == 24, 'incomplete equivalent fixtures')
    require(set(groups) == {(label, arm) for label in labels for arm in expected_roles}, 'incomplete arms')
    require(all(len(report['full_body_digests'][label]) == 11 for label in labels), 'full JSON hash coverage')

    print(f"{report['pg']} | driver {report['driver']} | candidate {report['candidate']}")
    print('population  arm  case  HTTP_ms_median  SQL_buffers_per_request')
    for (label, arm), pair in sorted(groups.items()):
        require({row['rep'] for row in pair} == {1, 2} and len(pair) == 2, 'opposite ordering')
        for case in sorted(required_cases):
            samples = [ms for row in pair for ms in row['detail'][case]['ms']]
            buffers = [sum(q['buffers_per_call'] * q['calls'] / len(row['detail'][case]['ms'])
                           for q in row['detail'][case]['sql'].values()) for row in pair]
            print(label, arm, case, number(samples), number(buffers))
    print('population  arm  index_bytes  accepted_s  live_WAL_B  controlled_WAL_B  forced_GIN_cleanup_B  HOT')
    for (label, arm), pair in sorted(groups.items()):
        print(label, arm,
              number([sum(ix['bytes'] for ix in row['index'].values()) for row in pair]),
              number([row['sender']['per_s'] for row in pair]),
              number([row['sender']['wal_bytes'] for row in pair]),
              number([row['writes']['wal_bytes'] for row in pair]),
              number([sum(p['wal_bytes'] for p in row['writes']['pending_cleanup'].values()) for row in pair]),
              number([row['writes']['hot_updates'] for row in pair]))


def summarize_small(report):
    require({r['rows'] for r in report} == {115, 1015, 10015}, 'missing small size')
    print('rows  feature  case  HTTP_ms_median')
    for entry in report:
        rows = entry['results']
        require([r['enabled'] for r in rows] == [False, True, True, False], 'missing small orders')
        for enabled in (False, True):
            for name in sorted(rows[0]['cases']):
                samples = [ms for row in rows if row['enabled'] == enabled for ms in row['cases'][name]['ms']]
                require(len(samples) == 16, 'incomplete small group')
                print(entry['rows'], enabled, name, number(samples))
        if entry.get('wide'):
            visits = entry['wide']['visits']
            require(len(visits) == 6, 'missing wide orders')
            print('wide_candidate  feature  case  HTTP_ms_median  canonical_bytes  probe_rows')
            for arm, enabled in (('previous', False), ('previous', True), ('candidate', True)):
                trials = [v for v in visits if v['arm'] == arm and v['enabled'] == enabled]
                require(len(trials) == 2, 'wide case count')
                for name in ('latest-receipt', 'ambiguous-equal-receipt'):
                    pair = [visit['detail'][name] for visit in trials]
                    require(pair[0]['sha256'] == pair[1]['sha256'], 'wide response drift')
                    print(arm, enabled, name, number([x for case in pair for x in case['ms']]),
                          pair[0]['canonical_bytes'], pair[0]['sql'].get('probe', {}).get('rows_per_call', 0))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('files', type=Path, nargs='+')
    for path in parser.parse_args().files:
        data = read(path)
        (summarize_small if isinstance(data, list) else summarize_full)(data)
