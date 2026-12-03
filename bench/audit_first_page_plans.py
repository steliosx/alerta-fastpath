"""Audit scope, completion, statement and concurrency controls for the retained query trials."""
from collections import defaultdict
import gzip
import json
from pathlib import Path
from statistics import median


RESULTS = Path(__file__).parent / 'results'
SOURCES = {
    'lateral':'981d79156a5aa6af3fffa62d455322ab1194c180',
    'scalar':'8a3dc6ee93218a8cb7a207516fdb227d637d58c6',
    'narrow':'7da23c695b45836a79113226990a888b2616e0aa',
    'narrowpaired':'7da23c695b45836a79113226990a888b2616e0aa',
}


def compare(label, source):
    with gzip.open(RESULTS/f'2026-12-03-page-plans-{label}.json.gz','rt') as file:
        data = json.load(file)
    assert data['application'] == source and data['rows'] == 100000
    assert data.get('paired',False) == (label == 'narrowpaired')
    assert set(data['site_loaders']) == {'model','record','backend'}
    assert all(row == {'ordinary_counts':1,'combined':0} for row in data['site_loaders'].values())
    cases = {f'{desk}/{size}' for desk in ('large','quiet','missing') for size in (10,100)}
    assert set(data['http_digests']) == cases
    assert all(len(bytes.fromhex(h)) == 32 for h in data['http_digests'].values())
    expected = {(repeat,index,rtt,on) for repeat in (1,2) for index in (False,True)
                for rtt in (0,50) for on in (False,True)}
    samples = defaultdict(list)
    for run in data['runs']:
        index, rtt, on = run['indexed'], run['rtt_ms'], run['combined']
        expected.remove((run['repeat'], index, rtt, on))
        assert run['statements'] == dict(ordinary_counts=0 if on else 24, combined=24 if on else 0)
        assert set(run['samples_ms']) == cases
        for case, values in run['samples_ms'].items():
            assert len(values) == 4 and min(values) > 0
            samples[index,rtt,case,on].extend(values)
        for name, before, after in [('open-to-closed',1,0),('closed-to-open',0,1)]:
            rows = before if on else after
            assert run['concurrent'][name] == dict(rows=rows, count_distribution_total=before,
                                                    reported_total=before if rows else 0, fresh_page_total=after)
        assert set(run['plans']) == ({'large','quiet','missing'} if rtt == 0 else set())
        for plans in run['plans'].values():
            assert set(plans) == ({'combined'} if on else {'list','counts'})
            assert all(p['ms'] > 0 and 'Actual Loops' in p['plan'] for p in plans.values())
    assert not expected
    print(label)
    for index, rtt, case in sorted({key[:3] for key in samples}):
        ms = [median(samples[index,rtt,case,on]) for on in (False,True)]
        print(f"indexed={index} rtt={rtt} {case:<11} {ms[0]:.2f} -> {ms[1]:.2f} ms")


if __name__ == '__main__':
    for variant, head in SOURCES.items():
        compare(variant, head)
