"""Check full-page source, routing, snapshots and measured medians in both worker assignments."""
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
from statistics import median


def audit(path):
    with gzip.open(path, 'rt') as stream:
        result = json.load(stream)
    assert result['application'] == '8a3dc6ee93218a8cb7a207516fdb227d637d58c6'
    assert result['harness'] == 'c7134d7303f23629339fa7362cf82bd2256ccb0f'
    assert result['rows'] == 12000 and result['rtt_ms'] == 50
    assert result['coherent_slot'] in (1, 2) and result['postgres'].startswith('16.16')
    assert 0 < result['calibration']['local'] < 10 and result['calibration']['remote'] > 45
    assert [(p['writer'],p['timeline']) for p in result['phases']] == [('a','00000001'),('b','00000002'),('a','00000003')]
    grouped = defaultdict(list)
    coverage = Counter()
    for index, phase in enumerate(result['phases']):
        assert len(phase['samples']) == 208 and phase['fence']
        for tenant, total in [('west',11899), ('east',101)]:
            truth = phase['truths'][tenant]
            assert truth['total'] == sum(truth['severity'].values()) == sum(truth['status'].values()) == total
            assert truth['texts'][0] == f'full page marker {index}' and len(set(truth['ids'])) == 10
            matching = [row for row in phase['samples'] if row['customer'] == tenant]
            assert len(matching) == 104 and len({r['digest'] for r in matching}) == 1
        for sample in phase['samples']:
            assert len(sample['digest']) == 64 and sample['bytes'] > 0 and sample['ms'] > 0
            assert (sample['phase'],sample['writer']) == (index,phase['writer'])
            side, slot = sample['app'].split('-')
            ingress = sample['path'] == 'ingress'
            assert side == (phase['writer'] if ingress else sample['site'])
            assert slot in ('app1','app2') and (ingress or slot == sample['path'])
            combined = slot == 'app' + str(result['coherent_slot'])
            assert sample['option'] == ('coherent' if combined else 'split')
            assert sample['statements'] == ('combined' if combined else 'counts,list')
            if sample['round'] > 0:
                placement = 'writer' if sample['site'] == phase['writer'] else 'remote'
                grouped[placement,'ingress' if ingress else 'direct',sample['customer'],sample['option']].append(sample['ms'])
                coverage[index,placement, 'ingress' if ingress else 'direct',sample['customer'],sample['option']] += 1
    assert sum(map(len, grouped.values())) == 576
    assert len(result['switches']) == 2
    for change in result['switches']:
        probes = change['facts']['samples']
        assert change['accepted'] == sum(r['put_status'] == 200 for r in probes)
        assert change['confirmed'] == sum(r['confirmed'] for r in probes)
        assert set(change['facts']['first_confirmed_from_new_primary_ms']) == {'a','b'}
    print(f"Worker {result['coherent_slot']} used coherent pages")
    for key in sorted(grouped):
        series = grouped[key]
        print(*key, f'{len(series)} samples, {median(series):.2f} ms median')
    missing = [(p, side, path, tenant, option) for p in range(3) for side in ('writer','remote')
               for path in ('ingress','direct') for tenant in ('west','east') for option in ('coherent','split')
               if (p,side,path,tenant,option) not in coverage]
    print('Empty warm cells:', missing)
    return result['coherent_slot']


if __name__ == '__main__':
    folder = Path(__file__).parent / 'results'
    assert {audit(path) for path in sorted(folder.glob('2026-12-03-ha-page-slot*.json.gz'))} == {1, 2}
