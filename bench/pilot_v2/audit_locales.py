"""Verify the PG19 locale matrix from retained JSON, without installed dependencies."""
import argparse
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path
from summary import check


PROFILES = {
    'libc-C-default': ('c', 'default'),
    'libc-UTF8-default': ('c', 'default'),
    'icu-en-US-default': ('i', 'default'),
    'libc-UTF8-C-columns': ('c', 'C'),
    'icu-en-US-C-columns': ('i', 'C'),
}
PRODUCT = 'bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c'
HARNESS = 'abe02459e16ce06a0f4cb18e9515f5b8de36e954'
WHEEL = '3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef'


def required(test, description):
    if not test:
        raise ValueError(description)


def verify_sql(profile, capable):
    page_on, receipt_on = profile['flags']
    site = profile['site']
    suffix = '_paired' if site == 'paired-counts' else ''
    cases = {'ordered', 'empty', 'with-raw', 'with-history', 'all-fields', 'second-page'}
    roles = {'east', 'west', 'all', 'empty'}
    required(set(profile['public_list_sql']) == {r + '/' + c for r in roles for c in cases}, 'page cases')
    for request, observed in profile['public_list_sql'].items():
        case = request.split('/')[1]
        if page_on and case not in {'all-fields', 'second-page'} and site not in {'page', 'both'}:
            expected = {'combined' + suffix: 1}
        else:
            expected = {'counts' + suffix: 1, 'page': 1}
        required(observed == expected, (request, observed, expected))

    direct = {'hot-primary', 'live-parent', 'primary-precedence'}
    short = {'short-uuid', 'short-legacy-regex', 'custom-prefix'}
    ambiguous = {'admin-ambiguous', 'ambiguous-equal-receipt'}
    others = {'foreign-primary-decoy', 'latest-receipt', 'live-current', 'live-stale',
              'live-foreign', 'same-parent-two-arms', 'scoped-shared', 'stale-or-missing',
              'stored-long-id', 'stored-long-receipt', 'stored-upper-id', 'uppercase-input',
              'wrong-tenant'}
    required(set(profile['public_detail_sql']) == direct | short | ambiguous | others, 'detail cases')
    for name, observed in profile['public_detail_sql'].items():
        expected = {}
        if name not in short and name != 'uppercase-input':
            expected['primary'] = 1
        allowed = receipt_on and site not in {'both', 'detail'} and name not in direct | short
        if allowed:
            expected['receipt'] = 1
        if name not in direct and (not allowed or not capable or name in ambiguous):
            expected['regex'] = 1
        required(observed == expected, (name, observed, expected))


def inspect(directory, wheel=None):
    totals = Counter()
    rows = []
    harnesses = set()
    for name, (provider, column) in PROFILES.items():
        path = directory / f'{name}.json.gz'
        data = json.loads(gzip.decompress(path.read_bytes()))
        original = check(data, wheel)
        required(data['locale_profile'] == name and data['product'] == PRODUCT, name)
        required(data['wheel']['sha256'] == WHEEL and data['wheel']['bytes'] == 214087, name)
        required(data['postgres'].startswith('postgres (PostgreSQL) 19.0'), data['postgres'])
        harnesses.add(data['harness'])
        for layout, cat in data['catalogs'].items():
            required(cat['provider'] == provider and len(cat['attributes']) == 2 and
                     all(a[1:3] == ['pg_catalog', column] for a in cat['attributes']), (name, layout))
            required(len(cat['index_expressions']) == (2 if layout == 'present' else 0), (name, layout))
            expected_admission = layout == 'present' and (column == 'C' or name == 'libc-C-default')
            required(cat['actual_capability'] is expected_admission, (name, layout, 'receipt capability'))
        for p in data['profiles']:
            fresh = p['new_receipts']
            required((fresh['verified_posts'], fresh['verified_commits'], fresh['distinct_receipts'],
                      fresh['final_duplicate_count']) == (3, 3, 3, 2), (name, p['site']))
            active = p['flags'][1] and p['site'] not in {'detail','both'}
            capable = data['catalogs'][p['layout']]['actual_capability']
            verify_sql(p, capable)
            expected = {'primary': 1}
            if active:
                expected['receipt'] = 1
            if not (active and capable):
                expected['regex'] = 1
            for scope, status in [('current', 200), ('stale', 404), ('foreign', 404)]:
                required(fresh['readback'][scope] == dict(status=status, sql=expected),
                         (name, p['site'], p['flags'], scope, fresh['readback'][scope], expected))
                totals['fresh_'+scope] += 1
            totals['fresh_commits'] += fresh['verified_commits']
            totals['profiles'] += 1
        totals.update(list_requests=original['list_requests'], detail_requests=original['detail_requests'])
        present = data['catalogs']['present']
        rows.append(dict(profile=name, provider=provider, lc_collate=present['lc_collate'], lc_ctype=present['lc_ctype'],
                         database_locale=present['locale'], database_version=present['version'], column=column,
                         ready_with_indexes=present['actual_capability'], sql_sha256=present['capability_sql_sha256'],
                         compressed_bytes=path.stat().st_size, compressed_sha256=sha256(path.read_bytes()).hexdigest()))
    required(harnesses == {HARNESS}, 'Unexpected harness')
    required(len({r['sql_sha256'] for r in rows}) == 1, 'Multiple sparse-gate definitions')
    return dict(product=PRODUCT, harness=harnesses.pop(), wheel_sha256=WHEEL, rows=rows, totals=totals)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--wheel', type=Path)
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError('The original fixture summary requires ordinary Python assertions')
    print(json.dumps(inspect(args.directory, args.wheel), indent=2))
