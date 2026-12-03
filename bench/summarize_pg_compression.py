"""Verify the crossed PostgreSQL/TOAST result and report each depth and both endpoint tails."""
import argparse
import gzip
import json
import math
from pathlib import Path

from summarize_postgres_versions import PRODUCT, require


def pctl(values, q):
    return round(sorted(values)[math.ceil(q * len(values)) - 1], 3)


def summarize(raw):
    base_order = [('18','pglz'), ('19','lz4'), ('18','lz4'), ('19','pglz')]
    require(raw['app'] == PRODUCT and raw['targets_per_phase'] == 240 and raw['fixture_alerts'] == 100000,
            'Unexpected source or sample size')
    require([(c['major'],c['codec']) for c in raw['cells']] == base_order+list(reversed(base_order)),
            'Missing counterbalance or crossed setting')
    require(len({c['version'] for c in raw['cells']}) == 2 and {c['jit'] for c in raw['cells']} == {'off'},
            'Unexpected JIT setting or binary change')
    output = {}
    for depth in (1,100):
        checks = {p['targets']['logical_sha256'] for cell in raw['cells'] for p in cell['phases'] if p['depth'] == depth}
        require(len(checks) == 1, 'Logical target IDs or initial history contents differ across settings')
        for major, codec in base_order:
            cells = [c for c in raw['cells'] if (c['major'],c['codec']) == (major,codec)]
            require(len(cells) == 2 and [p['depth'] for p in cells[0]['phases']] ==
                    list(reversed([p['depth'] for p in cells[1]['phases']])), 'Unbalanced history shape order')
            phases = [p for cell in cells for p in cell['phases'] if p['depth'] == depth]
            for p in phases:
                require(p['targets']['actual_codec'] == ('uncompressed' if depth == 1 else codec)
                        and p['targets']['target_count'] == len(p['samples']) == p['verified_receipts'] ==
                        p['verified_history_tails'] == raw['targets_per_phase'], 'Wrong codec, history, count or receipt')
                require((p['replay_http'],p['changed_replay_http'],p['foreign_read_http']) == (200,409,404),
                        'Idempotency/tenant gate failed')
                require(p['wal_bytes'] > 0 and sum(p['worker_ticks']) > 0 and sum(p['postgres_tree_ticks']) > 0,
                        'Missing physical resource measurement')
            target_sizes = {p['targets']['stored_value_bytes'] for p in phases}
            require(len(target_sizes) == 1 and cells[0]['seed']['by_actual_history_codec'] ==
                    cells[1]['seed']['by_actual_history_codec'], 'Initial value storage was unstable')
            samples = [s for p in phases for s in p['samples']]
            n = len(samples)
            ticks = raw['linux_ticks_per_second']
            result = {'confirmed_acks_and_reads':n, 'target_bytes_before_each':round(target_sizes.pop()/240,2),
                      'target_bytes_after_each':round(sum(p['stored_history_bytes_after'] for p in phases)/n,2),
                      'wal_bytes_per_ack_with_read':round(sum(p['wal_bytes'] for p in phases)/n,2),
                      'worker_cpu_ms_per_ack_with_read':round(1000*sum(sum(p['worker_ticks']) for p in phases)/ticks/n,3),
                      'postgres_cpu_ms_per_ack_with_read':round(1000*sum(sum(p['postgres_tree_ticks']) for p in phases)/ticks/n,3),
                      'closed_loop_pairs_per_second':round(1000*n/sum(p['wall_ms'] for p in phases),2)}
            for index, label in enumerate(('ack','readback')):
                times = [v[index] for v in samples]
                result[label] = {'p50':pctl(times,.50), 'p95':pctl(times,.95), 'p99':pctl(times,.99),
                                 'p99_by_repeat':[pctl([v[index] for v in p['samples']],.99) for p in phases]}
            output[f'{major}/{codec}/{depth}'] = result
    return output


def summarize_wal(raw):
    require(raw['app'] == PRODUCT and len(raw['cells']) == 4, 'Wrong WAL cohort')
    summaries = {}
    for cell in raw['cells']:
        require(cell['jit'] == 'off' and len(cell['phases']) == 4, 'Missing WAL mode or history shape')
        for p in cell['phases']:
            count = raw['targets_per_phase']
            require(len(p['samples']) == p['verified_history_tails'] == p['verified_receipts'] == count == 240,
                    'Unverified WAL traffic')
            require(p['targets']['actual_codec'] == ('uncompressed' if p['depth'] == 1 else cell['codec']),
                    'Target storage differed in WAL cohort')
            inv = p['wal_inventory']
            parts = (inv['fpi_bytes'], inv['non_fpi_record_bytes'], inv['lsn_framing_bytes'])
            require(sum(parts) == p['wal_bytes'] and min(parts) >= 0, 'WAL byte totals do not reconcile')
            require(sum(r['image_bytes'] for r in inv['block_relations'].values()) == inv['fpi_bytes']
                    == sum(r['image_bytes'] for r in inv['record_classes'].values()), 'Full-page image totals differ')
            key = f"{cell['major']}/{cell['codec']}/{p['depth']}/{p['wal_mode']}"
            require(key not in summaries and p['wal_mode'] in ('after_checkpoint','after_reshape'), 'Duplicate WAL cell')
            summaries[key] = {'total_per_pair':round(p['wal_bytes']/count,2),
                              'fpi_per_pair':round(parts[0]/count,2),
                              'non_fpi_record_per_pair':round(parts[1]/count,2),
                              'framing_per_pair':round(parts[2]/count,2),
                              'largest_fpi_relations':sorted([(name, round(v['image_bytes']/count,2)) for name,v in
                                   inv['block_relations'].items() if v['image_bytes']], key=lambda t:-t[1])[:4]}
    require(len(summaries) == 16, 'Incomplete WAL comparisons')
    return summaries


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('sample',type=Path)
    args = parser.parse_args()
    opener = gzip.open if args.sample.suffix == '.gz' else open
    with opener(args.sample,'rt') as stream:
        data = json.load(stream)
        analyze = summarize_wal if data['cells'][0]['phases'][0].get('wal_inventory') else summarize
        print(json.dumps(analyze(data),indent=2))
