"""Summarize matched HTTP and statement costs of the optional first-page experiment."""
import argparse
from collections import defaultdict
import gzip
import json
from math import ceil
from pathlib import Path
from statistics import median


def main(path):
    with (gzip.open(path,'rt') if path.suffix=='.gz' else path.open()) as f:
        data=json.load(f)
    print('Calibration:',data['calibration'])
    for arm in (False,True):
        rows=[r for r in data['deadlines'] if r['combined']==arm]
        statuses=[v for r in rows for v in r['http_status']]
        print('Held-out combined',arm, {s:statuses.count(s) for s in set(statuses)})
    print('Custom schema',data['site_enum'])
    grouped=defaultdict(list)
    for run in data['runs']:
        for case,cell in run['cases'].items():
            grouped[run['indexed'],run['work_mem'],case,run['combined']].append(cell)
    for indexed,wm,case,arm in grouped:
        if arm: continue
        stats=[]
        for flag in (False,True):
            cells=grouped[indexed,wm,case,flag]
            times=[ms for c in cells for ms in c['http_ms']]
            sizes={size for c in cells for size in c['bytes']}
            assert len(times)==20 and all(s==200 for c in cells for s in c['http_status'])
            stats.append((round(median(times),2), round(sorted(times)[ceil(.95*len(times))-1],2),
                          round(median(sum(st['avg_ms'] for st in c['sql'].values()) for c in cells),2),
                          sum(st['temp_writes'] for c in cells for st in c['sql'].values())/len(times),
                          min(sizes),max(sizes)))
        print(indexed,wm,case,*stats)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('evidence',type=Path)
    main(p.parse_args().evidence)
