"""Verify a full guarded-queue run and print paired latency, sender WAL and index sizes."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median


def summarize(raw):
    control = '981e7fe3a5019eed14af5e8c56e6bf3b564c996e'
    candidate = 'aea59a1406dc06f92dcb033de2ce33dd7634fd5c'
    phases = raw['phases']
    assert raw['control'] == control and raw['candidate'] == candidate
    assert raw['rows'] == 100000 and len(phases) == 16
    assert len({p['digest'] for p in phases}) == 1
    assert raw['index_controls']['binary_compatible_other_input'] == []
    for p in phases:
        active = sorted(set(p['layout']) & {'severity', 'status'}) if p['arm'] == 'candidate' else []
        assert p['fields']['admitted'] == active
        assert all(value == (key.split('/')[0] != 'shared' and key.split('/')[1] in active)
                   for key, value in p['fields']['hint'].items())
        for change in p['mutation'].values():
            assert change == {'modified': 4, 'current_rows_verified': 10, 'cross_principal': 400, 'changed_filter': 400}
        assert p['senders']['parents'] == 80 and p['senders']['distinct_receipts'] == 160
        assert all(len(arr) == 80 for arr in p['senders']['http_ms'].values())
        assert len(p['reads']) == 27 and all(len(arr) == 8 for arr in p['reads'].values())
    summary = {}
    for layout in sorted({tuple(p['layout']) for p in phases}):
        members = [p for p in phases if tuple(p['layout']) == layout]
        assert sorted((p['rep'], p['arm']) for p in members) == [
            (1,'candidate'),(1,'control'),(2,'candidate'),(2,'control')]
        result = {}
        for arm in ('control','candidate'):
            rows = [p for p in members if p['arm'] == arm]
            result[arm] = {'reads_p50_ms': {key: round(median([ms for p in rows for ms in p['reads'][key]]),3)
                                                for key in rows[0]['reads']},
                           'writes_p50_ms': {key: round(median([ms for p in rows for ms in p['senders']['http_ms'][key]]),3)
                                                 for key in ('generic','zabbix')},
                           'physical_wal_bytes_per_run': [p['senders']['physical_wal_bytes'] for p in rows],
                           'index_bytes_each_run': [p['index_bytes'] for p in rows]}
        summary['+'.join(layout)] = result
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('measurement', type=Path)
    args = parser.parse_args()
    with gzip.open(args.measurement,'rt') as stream:
        print(json.dumps(summarize(json.load(stream)),indent=2))
