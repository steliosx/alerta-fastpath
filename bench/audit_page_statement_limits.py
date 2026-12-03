"""Independently reconstruct public first-page deadline admission from stored HTTP responses."""
import gzip
import json
from pathlib import Path
from statistics import median

from audit_first_page_plans import RESULTS, SOURCES


def verify(order, variant):
    path = RESULTS / f'2026-12-03-page-limits-{variant}-{order}.json.gz'
    with gzip.open(path,'rt') as file:
        data = json.load(file)
    assert data['variant'] == variant and data['application'] == SOURCES[variant]
    assert data['rows'] == 100000 and len(data['runs']) == 16
    for site_case in data['site_enum'].values():
        assert site_case['names_match'] and site_case['expected'] == site_case['actual']
        assert site_case['expected_total'] == site_case['actual_total']
    assert all(all(code==200 for code in case['http_status'])
               for row in data['runs'] for case in row['cases'].values())
    calibration, = data['calibration']
    thresholds = {86,150,calibration['timeout_ms']}
    status = {}
    for threshold in sorted(thresholds):
        for flag in (False,True):
            parts = [row for row in data['deadlines'] if row['timeout_ms']==threshold and row['combined']==flag]
            assert {row['repeat'] for row in parts} == {0,1} and len(parts)==2
            codes = [code for row in parts for code in row['http_status']]
            assert len(codes)==24 and all(code in (200,500) for code in codes)
            for row in parts:
                assert len(row['errors'])==sum(code!=200 for code in row['http_status'])
            status[threshold,flag]=codes.count(200)
    print(order,variant)
    for threshold in sorted(thresholds):
        print(f"  {threshold} ms: ordinary {status[threshold,False]}/24, single {status[threshold,True]}/24")
    for indexed in (False,True):
        latency = []
        for flag in (False,True):
            times = [ms for row in data['runs'] if row['indexed']==indexed and row['work_mem']=='4MB'
                     and row['combined']==flag for ms in row['cases']['busy-filter']['http_ms']]
            assert len(times)==20
            latency.append(median(times))
        print(f"  indexed={indexed} ordinary {latency[0]:.2f} ms, single {latency[1]:.2f} ms")


if __name__ == '__main__':
    for name in ('lateral','scalar','narrow'):
        for order in ('forward','reverse'):
            verify(order,name)
