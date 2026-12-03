"""Compute paired observed differences with nearest-rank response percentiles."""
import gzip
import json
import math
from pathlib import Path
import statistics
import sys


def percentile(values, q):
    return sorted(values)[math.ceil(len(values)*q)-1]


def main(path):
    opener = gzip.open if path.suffix=='.gz' else open
    with opener(path,'rt') as fh:
        data=json.load(fh)
    print('mode | offers per arm | worker CPU ms/receipt control → deferred | paired median CPU change (range) | HTTP p50 control → deferred | HTTP p95 control → deferred')
    for mode in dict.fromkeys(cell['mode'] for cell in data['rounds']):
        cells=[cell for cell in data['rounds'] if cell['mode']==mode]
        cpu=[]
        lat=[]
        for arm in ('control','candidate'):
            cpu.append([cell[arm]['worker_cpu_ms']/cell[arm]['offers'] for cell in cells])
            lat.append([us/1000 for cell in cells for us in cell[arm]['samples_us']])
        pairs=[(y/x-1)*100 for x,y in zip(*cpu)]
        print(f"{mode} | {len(lat[0])} | {statistics.mean(cpu[0]):.3f} → {statistics.mean(cpu[1]):.3f} | "
              f"{statistics.median(pairs):+.1f}% ({min(pairs):+.1f} to {max(pairs):+.1f}) | "
              f"{statistics.median(lat[0]):.2f} → {statistics.median(lat[1]):.2f} | "
              f"{percentile(lat[0],.95):.2f} → {percentile(lat[1],.95):.2f}")
    print('Largest cell p99 scheduling lag (ms)',max(percentile(cell[a]['start_lag_us'],.99) for cell in data['rounds'] for a in ('control','candidate'))/1000)
    print('Largest cell duration (s)',max(cell[a]['elapsed_s'] for cell in data['rounds'] for a in ('control','candidate')))


if __name__=='__main__':
    main(Path(sys.argv[1]))
