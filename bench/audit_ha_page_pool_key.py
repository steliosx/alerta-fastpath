"""Replay the recorded role, API contract, credential and connection-budget checks."""
from collections import Counter, defaultdict
import gzip
from itertools import product
import json
from pathlib import Path
from statistics import median


MODES = list(product(('native', 'pgbouncer'), ('ordinary', 'atomic'), (1, 2)))
TENANTS = {'west': 11899, 'east': 101}
CONTROLS = [
    ('valid', 200, 2), ('expired', 401, 2),
    ('scope_removed', 403, 4), ('deleted', 401, None),
]


def verify(result, *, modes=MODES, harness='383da1aa6c49bb54d05b34fec53601c464d10bd7'):
    pool, key, slot = mode = (result['pool'], result['key_mode'], result['coherent_slot'])
    assert mode in modes
    assert result['application'] == '8a3dc6ee93218a8cb7a207516fdb227d637d58c6'
    assert result['harness'] == harness
    assert result['postgres'].startswith('16.16') and result['rtt_ms'] == 50 and result['rows'] == sum(TENANTS.values())
    assert 0 < result['calibration']['local'] < 10 and result['calibration']['remote'] > 45
    if pool in ('pgbouncer', 'layered'):
        assert result['allocations'] == {s: {'fastpath': {'database':'fastpath', 'pool_size':2, 'max_connections':2}} for s in ('a','b')}
        assert 'pgbouncer' in result['pgbouncer'].lower()
    assert [(p['writer'],p['timeline']) for p in result['phases']] == [('a','00000001'),('b','00000002'),('a','00000003')]
    latencies = defaultdict(list)
    routes = {}
    for index, phase in enumerate(result['phases']):
        assert phase['fence'] and phase['key_counts'] == {'east':104, 'west':104}
        assert phase['key_controls'] == [dict(state=state, status=[code,code], uses=count) for state,code,count in CONTROLS]
        samples = phase['samples']
        assert len(samples) == 208
        for tenant, count in TENANTS.items():
            truth = phase['truths'][tenant]
            assert truth['total'] == count == sum(truth['status'].values()) == sum(truth['severity'].values())
            assert len(set(truth['ids'])) == 10 and truth['texts'][0] == f'full page marker {index}'
            digest = {r['digest'] for r in samples if r['customer'] == tenant}
            assert len(digest) == 1 and len(digest.pop()) == 64
        coverage = Counter()
        ingress = Counter()
        for r in samples:
            assert r['phase'] == index and r['writer'] == phase['writer'] and r['ms'] > 0 and r['bytes'] > 0
            site, app = r['app'].split('-')
            assert r['customer'] in TENANTS and r['site'] in ('a','b') and app in ('app1','app2')
            coverage[r['round'], r['site'], r['customer'],r['path']] += 1
            through_proxy = r['path'] == 'ingress'
            assert site == (phase['writer'] if through_proxy else r['site'])
            assert through_proxy or app == r['path']
            coherent = app == f'app{slot}'
            assert r['option'] == ('coherent' if coherent else 'split')
            assert r['statements'] == ('combined' if coherent else 'counts,list')
            assert r['key_steps'] == ('atomic' if key == 'atomic' else 'read,account')
            if through_proxy:
                ingress[r['site'], app] += 1
            if r['round'] > 0:
                placement = 'writer' if r['site'] == phase['writer'] else 'remote'
                latencies[placement,'ingress' if through_proxy else 'direct',r['customer'],r['option']].append(r['ms'])
        expected = Counter({(n,s,t,p): 2 if p=='ingress' else 1 for n,s,t,p in product(range(13),('a','b'),TENANTS,('app1','app2','ingress'))})
        assert coverage == expected
        for s in ('a','b'):
            routes[index,s] = tuple(ingress[s,a] for a in ('app1','app2'))
    assert sum(map(len,latencies.values())) == 576
    assert len(result['switches']) == 2
    for change in result['switches']:
        probes = change['facts']['samples']
        assert change['accepted'] == sum(r['put_status'] == 200 for r in probes)
        assert change['confirmed'] == sum(r['confirmed'] for r in probes)
        assert set(change['facts']['first_confirmed_from_new_primary_ms']) == {'a','b'}
    return mode, latencies, routes


def main():
    directory = Path(__file__).resolve().parent / 'results'
    observed = set()
    for path in sorted(directory.glob('2026-12-03-ha-pool-key-*.json.gz')):
        with gzip.open(path, 'rt') as stream:
            mode, timings, routes = verify(json.load(stream))
        assert mode not in observed
        observed.add(mode)
        print(*mode, 'ingress distribution per phase (slot1, slot2):', routes)
        for group in sorted(timings):
            series = timings[group]
            print(*mode, *group, 'n',len(series),'median_ms', round(median(series), 2))
    assert observed == set(MODES)


if __name__ == '__main__':
    main()
