"""Verify dirty checkpoint and recovery evidence, retaining workload-specific matched intervals."""
import argparse
import gzip
import json
from pathlib import Path

from summarize_online_backup import quantiles, require, verify_receipts, verify_restore

MODES = ('control', 'fast', 'spread')
# Nominal fractional offsets fixed by bench/sustained_render.py at the recorded harness.
OFFSETS = {'admin': 0, 'acme': 0.5, 'zabbix': 0.25, 'generic': 0.75}


def totals(section):
    return {name: sum(lane[name] if name in ('offered', 'missed') else len(lane[name])
                      for lane in section.values()) for name in ('offered', 'missed', 'requests', 'errors')}


def verify(raw):
    require(raw['application'] == 'a6de776d6173f978aba4dbc19b61c40fce87549d'
            and raw['rows'] == 100000 and raw['duration_seconds'] == 75 and raw['backup_KiBps'] == 12288,
            'Wrong product, scale, duration or base copy cap')
    limits = raw['linux_limits']
    require(limits['cpu_cores'] == 2 and 12 <= limits['direct_128_MiB_per_second']['write'] <= 36
            and 23 <= limits['direct_128_MiB_per_second']['read'] <= 72, 'Missing resource calibration')
    kernel = limits['kernel_controls']
    require(kernel['cpu.max'].split() == ['200000', '100000'], 'Unexpected per-cgroup CPU quota')
    device = next((line.split() for line in kernel['io.max'].splitlines()
                   if line.split()[0] == limits['disk_major_minor']), [])
    require('rbps=64000000' in device and 'wbps=32000000' in device, 'Unexpected backing device limits')
    expected = [(1, 'spread')] if raw['smoke'] else [
        (cycle, mode) for cycle, order in ((1, MODES), (2, tuple(reversed(MODES)))) for mode in order]
    require([(p['cycle'], p['mode']) for p in raw['phases']] == expected, 'Wrong phase order')
    require(len({p['prepared']['id_set_md5'] for p in raw['phases']}) == 1, 'Different pre-dirtied IDs')
    require(len({(p['postgres'], p['history_oracles']['admin']['sha256'], p['history_oracles']['acme']['sha256'])
                 for p in raw['phases']}) == 1, 'Unequal database version or rendered histories')
    for key, minimum in (('database', 4096), ('alert_heap', 2500)):
        counts = [p['dirty_at_launch'][key] for p in raw['phases']]
        require(min(counts) >= minimum and max(counts) / min(counts) <= 1.04, 'Unequal dirty working sets')
    for p in raw['phases']:
        require(p['prepared']['rows'] == 8000 and p['management_launch_ms'] >= 5000,
                'Dirty row count or management launch mismatch')
        verify_receipts(p)
        for name, lane in p['lanes'].items():
            slots = [r[0] for r in lane['requests']]
            require(lane['offered'] == raw['rates'][name] * raw['duration_seconds'] and
                    lane['missed'] + len(slots) == lane['offered'] and len(set(slots)) == len(slots) and
                    not lane['errors'], 'Missing slot, wrong pacing or unexpected HTTP error')
        require(set(p['lanes']) == set(raw['rates']), 'Missing traffic lane')
        a, b = p['metrics_before']['checkpointer'], p['metrics_after']['checkpointer']
        if p['mode'] == 'control':
            require(p['backup'] is None and p['restore'] is None, 'Control took a backup')
            continue
        verify_restore(p)
        backup = p['backup']
        require(p['management_launch_ms'] <= backup['begin_ms'] < p['management_launch_ms'] + 250
                and backup['end_ms'] < raw['duration_seconds'] * 1000
                and b['buffers_written'] - a['buffers_written'] >= 4096 and backup['file_count'] > 0,
                'Missing dirty checkpoint or incomplete timed backup')


def diff(before, after):
    return {name: round(after[name] - value, 3) for name, value in before.items()}


def samples(phase, name, begin, end):
    return [ms for _, started, ms in phase['lanes'][name]['requests'] if begin <= started < end]


def interval_delivery(phase, name, rate, begin, end):
    lane = phase['lanes'][name]
    scheduled = {slot for slot in range(lane['offered'])
                 if begin <= 1000 * (slot + OFFSETS[name]) / rate < end}
    completed = {r[0] for r in lane['requests']}
    return {'offered': len(scheduled), 'completed': len(scheduled & completed),
            'missed': len(scheduled - completed)}


def report(raw):
    verify(raw)
    summary = {'limits': raw['linux_limits'], 'rounds': [], 'matched': {}}
    for p in raw['phases']:
        head, tail = p['metrics_before'], p['metrics_after']
        row = {'cycle': p['cycle'], 'mode': p['mode'], 'dirty_at_launch': p['dirty_at_launch'],
               'dirty_after_setup_checkpoint': p['prepared']['before'], 'totals': totals(p['lanes']),
               'checkpointer': diff(head['checkpointer'], tail['checkpointer']),
               'lanes': {name: {'completed': len(lane['requests']), 'missed': lane['missed'],
                                'p50_95_99_ms': quantiles([r[2] for r in lane['requests']])}
                         for name, lane in p['lanes'].items()},
               'wal_record_bytes': tail['wal_record_bytes'] - head['wal_record_bytes'],
               'wal_record_bytes_after_launch': tail['wal_record_bytes'] - p['snapshot_at_launch']['wal_record_bytes'],
               'wal_lsn_bytes': p['wal_lsn_bytes']}
        if p['backup']:
            changes = []
            for sample in p['observed_progress']:
                state = tuple(sample['basebackup'])
                if not changes or changes[-1][1] != state:
                    changes.append((sample['time_ms'], state))
            row['sampled_backup_transitions_ms'] = changes
            row['backup_s'] = p['backup']['duration_ms'] / 1000
            row['verify_ms'] = p['restore']['verify_ms']
            row['copy_to_db_verified_ms'] = p['restore']['copy_to_db_verified_ms']
            row['files'] = p['backup']['file_count']
            row['manifest_file_bytes'] = p['backup']['manifest_file_bytes']
        summary['rounds'].append(row)
    if raw['smoke']:
        return summary
    for mode in ('fast', 'spread'):
        endpoints = {}
        for name in raw['rates']:
            control_times, backup_times, rounds = [], [], []
            delivered = {arm: {'offered': 0, 'completed': 0, 'missed': 0} for arm in ('control', 'backup')}
            for p in (x for x in raw['phases'] if x['mode'] == mode):
                control = next(x for x in raw['phases'] if x['mode'] == 'control' and x['cycle'] == p['cycle'])
                begin, end = p['backup']['begin_ms'], p['backup']['end_ms']
                left, right = samples(control, name, begin, end), samples(p, name, begin, end)
                require(left and right, 'Missing measured traffic overlap')
                for arm, phase in (('control', control), ('backup', p)):
                    for key, val in interval_delivery(phase, name, raw['rates'][name], begin, end).items():
                        delivered[arm][key] += val
                control_times.extend(left)
                backup_times.extend(right)
                rounds.append({'cycle': p['cycle'], 'control_p50_95_99': quantiles(left),
                               'backup_p50_95_99': quantiles(right)})
            endpoints[name] = {'control_n': len(control_times), 'backup_n': len(backup_times),
                               'control_p50_95_99': quantiles(control_times),
                               'backup_p50_95_99': quantiles(backup_times),
                               'over_1s_control': sum(ms >= 1000 for ms in control_times),
                               'over_1s_backup': sum(ms >= 1000 for ms in backup_times),
                               'scheduled_delivery': delivered,
                               'rounds': rounds}
        summary['matched'][mode] = endpoints
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('record', type=Path)
    args = parser.parse_args()
    opener = gzip.open if args.record.suffix == '.gz' else open
    with opener(args.record, 'rt') as stream:
        print(json.dumps(report(json.load(stream)), indent=2))
