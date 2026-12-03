"""Reconstruct the timestamp, membership and database-query contract from retained HTTP evidence."""
import argparse
from collections import Counter
import gzip
from hashlib import md5
import json
from pathlib import Path
import re
from uuid import UUID

BASE = '41e5fb6e1109ac88361d47e9c172af4875eaeeb1'
CANDIDATE = '79b60dbaf6b91b4df8c38478391f72e101c93290'
PROFILES = {'upstream', 'default', 'off', 'strict', 'coherent', 'site-builder', 'site-parser'}
INVALID = {'blank', 'whitespace', 'date-without-fraction', 'bad-calendar', 'long-fraction',
           'same-twice', 'valid-first', 'bad-first'}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def identifier(number):
    return str(UUID(md5(f'pool-{number}'.encode(), usedforsecurity=False).hexdigest()))


def fixtures(expanded):
    # Timestamps are microseconds after midnight. The future sentinel falls outside request time.
    clock = 40_123_000
    times = {n: n * 1_000_000 for n in range(1, 1001)}
    times.update({39: clock, 40: clock, 41: clock + 1, 999: 10**20})
    bounds = {'all': (0, 10**20), 'current': (0, 10**19), 'through': (0, clock), 'recent': (clock, 10**19),
              'edge': (clock - 1, clock), 'next': (clock, clock + 1), 'empty': (clock, clock)}
    if expanded:
        times.update({42: clock + 999, 43: clock + 1_000})
        bounds.update({'cross-legacy': (clock, clock + 1_000), 'cross-exact': (clock + 999, clock + 1_000),
                       'through-next': (0, clock + 1), 'through-last': (0, clock + 999),
                       'through-aligned': (0, clock + 1_000)})
    results = {}
    for label, (low, high) in bounds.items():
        selected = sorted((n for n, stamp in times.items() if n not in (39, 500) and low < stamp <= high),
                          key=lambda n: (times[n], identifier(n)), reverse=True)
        results[label] = dict(ids=[identifier(n) for n in selected[:10]], total=len(selected),
                              severity=dict(Counter('normal' if n % 100 else 'critical' for n in selected)),
                              status={'open': len(selected)} if selected else {})
    return results


def expectations(profile, expanded):
    strict = profile in ('strict', 'coherent')
    result = dict(absent='current', **{'to-equal': 'through', 'to-legacy': 'through', 'lower-exclusive': 'recent',
                  'upper-inclusive': 'edge', 'single-microsecond': 'next', 'equal-bounds': 'empty', 'no-auth': 401,
                  'wrong-scope': 403, 'foreign-bound': 'empty', 'queue-valid': 'through', 'queue-invalid': 400,
                  'queue-repeat': 400, 'count-legacy': 'all',
                  'site-defined': 400 if strict else 'through' if profile.startswith('site-') else 'current'})
    if expanded:
        result.update({'single-microsecond': 'empty', 'cross-millisecond': 'cross-legacy',
                       'last-microsecond': 'through', 'aligned-millisecond': 'through-aligned',
                       'queue-next-microsecond': 'through-next', 'queue-last-microsecond': 'through-last',
                       'queue-aligned-millisecond': 'through-aligned'})
    for name in ('from-date', 'to-date'):
        for suffix in INVALID:
            legacy = 'current'
            if suffix in ('same-twice', 'valid-first'):
                legacy = 'through' if name == 'to-date' else 'recent'
            result[f'{name}/{suffix}'] = 400 if strict else legacy
    return result


def audit(payload):
    initial = payload['driver'] == 'd1372a658bc8ff37ab0c6bbdc6980deddf46e119'
    expanded = payload['driver'] == '3d6ec950ac2fb2367a03631059088f2192840e91'
    require(initial or expanded, 'fixture identity')
    truth = fixtures(expanded)
    require(payload['base'] == BASE and payload['candidate'] == CANDIDATE, 'source identity')
    require(payload['truth'] == truth, 'database fixture differs from reconstructed membership')
    require(set(payload['profiles']) == PROFILES, 'missing profile')
    require(set(payload['wheels']) == {BASE, CANDIDATE} and
            all(re.fullmatch(r'[0-9a-f]{64}', value) for value in payload['wheels'].values()), 'wheel provenance')
    totals = {}
    for profile, rows in payload['profiles'].items():
        wanted = expectations(profile, expanded)
        require(len(rows) == len(wanted) and {r['case'] for r in rows} == set(wanted), (profile, 'lost case'))
        accepted = rejected = queries = physical_differences = 0
        for row in rows:
            case = row['case']
            where = f'{profile}/{case}'
            target = wanted[case]
            require(row['http'] == (target if isinstance(target, int) else 200), f'{where} status {row["http"]}')
            require(row['expected'] == target, f'{where} harness oracle')
            if isinstance(target, int):
                require('mismatch' not in row, f'{where} unexpected assertion')
                require(not row['sql'] and not row['ids'] and row['error'], f'{where} performed a search or lacks an error')
                rejected += 1
                continue
            physical = {'single-microsecond': 'next', 'cross-millisecond': 'cross-exact',
                        'last-microsecond': 'through-last'}.get(case, target)
            legacy_target = 'empty' if case == 'single-microsecond' else target
            if initial:
                require(('mismatch' in row) == (case == 'single-microsecond'), f'{where} original assertion')
            else:
                require(row['physical_label'] == physical and 'mismatch' not in row, f'{where} evidence annotations')
            expected = truth[legacy_target]
            if truth[physical] != expected:
                physical_differences += 1
            queries += sum(row['sql'].values())
            accepted += 1
            if row['route'] != '/alerts/count':
                require(row['ids'] == expected['ids'] and row['customers'] == (['desk01'] if expected['ids'] else []),
                        f'{where} public IDs or customer')
            if row['route'] != '/alerts/queue':
                require(all(row[k] == expected[k] for k in ('total', 'status', 'severity')), f'{where} counts')
            if row['route'] == '/alerts':
                required_sql = {'coherent': 1} if profile == 'coherent' else {'full': 1, 'counts': 1}
                require(row['sql'] == required_sql, f'{where} search path {row["sql"]}')
            elif row['route'] == '/alerts/count':
                require(row['sql'] == {'counts': 1}, f'{where} separate count')
            else:
                require(row['sql'] == ({'queue': 1} if expanded else {'full': 1}), f'{where} queue read')
        require(physical_differences == (3 if expanded else 1), f'{profile} precision differences')
        totals[profile] = dict(accepted=accepted, rejected=rejected, alert_sql_calls=queries,
                               differences_from_physical_microseconds=physical_differences)
    return totals


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive', type=Path)
    args = parser.parse_args()
    with gzip.open(args.archive, 'rt') as stream:
        print(json.dumps(audit(json.load(stream)), indent=2, sort_keys=True))
