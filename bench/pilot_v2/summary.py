"""Reconcile a retained pilot qualification without an application or database."""
import argparse
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path


def check(data, wheel=None):
    profiles = data['profiles']
    assert len(profiles) == data['installed_profiles'] == 15
    expected = {(layout, (page, receipt)) for layout in ('present', 'absent')
                for page in (False, True) for receipt in (False, True)}
    assert {(p['layout'], tuple(p['flags'])) for p in profiles if p['site']=='stock'} == expected
    assert {data['wheel']['sha256']} == {p['loaded']['wheel_sha256'] for p in profiles}
    assert all(len(p['public_list_sql'])==24 and len(p['public_detail_sql'])==21 for p in profiles)
    assert len({json.dumps(p['loaded']['modules'], sort_keys=True) for p in profiles}) == 1
    reads = Counter()
    for p in profiles:
        for path in ('public_list_sql', 'public_detail_sql'):
            for counts in p[path].values():
                reads.update(counts)
    assert set(reads) == {'primary', 'receipt', 'regex', 'combined', 'counts', 'page', 'combined_paired', 'counts_paired'}
    if wheel:
        assert wheel.name == data['wheel']['name'] and wheel.stat().st_size == data['wheel']['bytes']
        assert sha256(wheel.read_bytes()).hexdigest() == data['wheel']['sha256']
    return dict(wheel=data['wheel'], product=data['product'], harness=data['harness'], postgres=data['postgres'],
                served_profiles=len(profiles), list_requests=24*len(profiles), detail_requests=21*len(profiles),
                observed_statements=reads, durable_parents=data['synthetic_parents'])


if __name__ == '__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('report', type=Path)
    p.add_argument('--wheel', type=Path)
    args=p.parse_args()
    if not __debug__:
        raise RuntimeError('qualification requires enabled assertions')
    opener=gzip.open if args.report.suffix=='.gz' else open
    with opener(args.report, 'rt') as f:
        print(json.dumps(check(json.load(f), args.wheel), indent=2))
