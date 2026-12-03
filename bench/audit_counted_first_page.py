"""Recompute the first-page timing and path checks from the retained HTTP evidence."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median

SOURCE = '995739cf79ef7fc148889c4601f63e59f647cdb8'
DRIVER = '2de82ac9a932c8231d6e97c7ddc4dd3938f0d703'


def inspect(path):
    with gzip.open(path, 'rt') as file:
        evidence = json.load(file)
    assert evidence['application'] == SOURCE and evidence['driver'] == DRIVER
    full = evidence['rows'] == 100000
    assert full or evidence['rows'] == 1000
    sizes = (10, 100) if full else (10,)
    rtts = (0, 50) if full else (0,)
    repeats = (1, 2) if full else (1,)
    cases = {f'{desk}/{n}' for desk in ('large','quiet','missing') for n in sizes}
    assert cases == set(evidence['http_digests'])
    assert all(len(bytes.fromhex(v)) == 32 for v in evidence['http_digests'].values())
    assert evidence['site_loaders'] == {kind: {'ordinary_counts':1, 'combined':0}
                                        for kind in ('model', 'record', 'backend')}
    seen = set()
    measured = {}
    count = 0
    for run in evidence['runs']:
        index, rtt, combined = run['indexed'], run['rtt_ms'], run['combined']
        key = run['repeat'], index, rtt, combined
        assert key not in seen
        seen.add(key)
        assert set(run['samples_ms']) == cases
        nsamples = 4 if full else 1
        expected = nsamples * len(cases)
        assert run['statements'] == {'ordinary_counts':0 if combined else expected,
                                     'combined':expected if combined else 0}
        for name, before, after in [('open-to-closed',1,0), ('closed-to-open',0,1)]:
            rows = before if combined else after
            assert run['concurrent'][name] == dict(rows=rows, count_distribution_total=before,
                                                    reported_total=before if rows else 0, fresh_page_total=after)
        for case, samples in run['samples_ms'].items():
            assert len(samples) == nsamples and min(samples) > 0
            measured.setdefault((index, rtt, case, combined), []).extend(samples)
            count += len(samples)
    assert seen == {(n,i,r,c) for n in repeats for i in (False,True) for r in rtts for c in (False,True)}
    print(f"{evidence['rows']} seeded rows, {count} timed public pages, {len(seen)*2} coordinated writes")
    for index in (False,True):
        for rtt in rtts:
            for case in sorted(cases):
                original, combined = (median(measured[index,rtt,case,flag]) for flag in (False,True))
                print(f'indexed={index} rtt={rtt} {case:<11} {original:7.2f} {combined:7.2f} ms')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path, nargs='+')
    for file in parser.parse_args().evidence:
        inspect(file)
