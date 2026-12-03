"""Check the two-worker and single-worker records for the signed housekeeping desk trial."""

import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
from statistics import median

SOURCE = '66bd579d70a85a8f9cbefc1171b72bb14b8e8e40'
DRIVER = 'e119b93d07461ca2fda301385ed4198d135f84e2de59ea4b189512c5edc15a3c'


def audit(path):
    with gzip.open(path, 'rt') as stream:
        data = json.load(stream)
    counts, reps = data['rows_per_group'], data['repetitions']
    workers = data['gunicorn']['workers']
    assert (counts, reps) in {(50, 2), (500, 4)}
    assert data['schema'] == 2 and data['mode'] == 'desk' and data['batch'] == 20
    assert data['source'] == {'commit': SOURCE, 'modified': False, 'driver_sha256': DRIVER}
    assert data['gunicorn'] == {'workers': workers, 'threads': 1, 'worker_class': 'sync'} and workers in {1,2}
    assert data['offer_interval_ms'] == 50 and data['desk_alerts'] == 2000 and data['other_tenant_alerts'] == 50
    assert len(data['groups']) == 16 and sum(g['predicted'] for g in data['groups'].values()) == 12
    assert not data['prediction_failures'] and not data['arm_differences_in_predicted_groups'] and not data['desk_problems']
    assert {g for g,n in data['arm_differences_by_group'].items() if n} == {'due_twice'}
    assert data['arm_differences_by_group']['due_twice'] == 3 * reps * counts
    assert len(data['isolation']) == 2 * reps
    assert all((r['other_tenant_read'],r['own_read']) == (404,200) for r in data['isolation'])
    for group in data['recorded_outcomes'].values():
        for arm_outcomes in group.values():
            assert sum(row['alerts'] for row in arm_outcomes) == counts * reps
    assert [row['arm'] for row in data['clones']] == (['route','driver','driver','route'] * (reps//2))
    output = {}
    for arm in ('route','driver'):
        phases = [c for c in data['clones'] if c['arm'] == arm]
        tally = Counter()
        intervals = []
        for c in phases:
            assert len(c['passes']) == 2 and not any('failed' in x for x in c['passes'])
            assert c['desk_requests_without_answer'] == 0 and not c['desk']['exhausted']
            desk = c['desk']; stats = desk['intervals']; active = stats['pass']; intervals.append(active)
            assert desk['requests'] == sum(v['requests'] for v in stats.values()) + desk['requests_across_a_limit']
            for v in stats.values():
                assert v['failed'] == 0 and v['requests'] == v['admitted'] == v['readbacks'] == v['ack_and_read_ms']['n']
                assert v['offers'] >= v['missed_offers'] >= 0
            assert active['requests_that_overlap_a_step'] <= active['requests']
            tally.update({k:active[k] for k in ('offers','missed_offers','requests','readbacks','requests_that_overlap_a_step')})
        qualified = all(data['gates'].values())
        values = {'maintenance_seconds': round(median(i['seconds'] for i in intervals),3),
                  'max_sampled_transaction_ms': max((i['longest_open_transaction_ms'] or 0) for i in intervals)}
        if qualified:
            values['ack_read_p95_ms'] = round(median(i['ack_and_read_ms']['p95_ms'] for i in intervals),3)
            assert values['ack_read_p95_ms'] == data['summary'][arm]['pass']['ack_and_read_p95_ms']
        else:
            assert not data['summary']
        output[arm] = {**tally, **values}
    return {'workers':workers, 'rows_per_group':counts, 'gates':data['gates'], 'arms':output}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('files', type=Path, nargs='+')
    for filename in parser.parse_args().files:
        print(json.dumps(audit(filename), sort_keys=True))
