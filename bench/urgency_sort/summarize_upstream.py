"""Summarize medians and empirical nearest-rank p95 for each matched upstream HTTP case."""
import argparse
import gzip
import json
from math import ceil
from pathlib import Path
from statistics import median


def metrics(samples):
    return median(samples), sorted(samples)[ceil(0.95 * len(samples)) - 1]


def main(path):
    with (gzip.open(path, 'rt') if path.suffix == '.gz' else path.open()) as f:
        data = json.load(f)
    for population in data['populations']:
        cells = population['cells']
        assert [(c['rep'], c['indexed']) for c in cells] == [(1, False), (1, True), (2, True), (2, False)]
        print(f"{population['population']}: {population['open_alerts']} open")
        for measure in ('pages', 'standalone_counts_ms'):
            for case in cells[0][measure]:
                values = []
                for indexed in (False, True):
                    samples = [ms for cell in cells if cell['indexed'] == indexed for ms in cell[measure][case]]
                    assert len(samples) == 16
                    values.append(metrics(samples))
                print(f"{measure}/{case}: " + " -> ".join(f"{p50:.2f}/{p95:.2f}" for p50, p95 in values))
        for c in cells:
            print('rep', c['rep'], 'index', c['index'], 'receipt', c['receipt_writes'], 'status', c['membership_writes'])
        print('tied digests matching across all visits', all(c['tie_digests'] == cells[0]['tie_digests'] for c in cells))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    main(parser.parse_args().evidence)
