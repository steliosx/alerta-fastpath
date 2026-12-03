"""Render every case of a validated transition-read report from a hosted workflow."""
import argparse
import gzip
import json
from math import ceil
from pathlib import Path
from statistics import median


def p95(samples):
    return sorted(samples)[ceil(.95 * len(samples)) - 1]


def row(name, arms):
    control = arms['control']
    candidate = arms['candidate']
    assert control['effect'] == candidate['effect']
    baseline = control['samples_ms']
    proposed = candidate['samples_ms']
    delta = median([b - a for a, b in zip(baseline, proposed, strict=True)])
    traces = [arm['history_selects'] for arm in (control, candidate)]
    packets = [[record['rows'] for record in queries] for queries in traces]
    size = [sum(record['datarow_bytes'] for record in queries) for queries in traces]
    transferred = ' → '.join('+'.join(map(str, parts)) for parts in packets)
    return (f"| {name.replace('/', ' / ')} | {median(baseline):.2f} → {median(proposed):.2f} "
            f"| {p95(baseline):.2f} → {p95(proposed):.2f} | {delta:+.2f} "
            f"| {transferred} | {size[0]:,} → {size[1]:,} |")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('report', type=Path)
    args = parser.parse_args()
    data = args.report.read_bytes()
    if data.startswith(b'\x1f\x8b'):
        data = gzip.decompress(data)
    trial = json.loads(data)
    print('| Fixture / request | Median ms, control → candidate | p95 ms, control → candidate | Median paired Δ ms | Rows transferred | DataRow bytes |')
    print('|---|---:|---:|---:|---|---:|')
    for name, arms in trial['cases'].items():
        print(row(name, arms))


if __name__ == '__main__':
    main()
