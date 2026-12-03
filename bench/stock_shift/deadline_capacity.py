"""Measure service-desk capacity against per-lane offer-to-completion deadlines."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))
from calibration_context import checkpoint, durable_commits, prepare
from duplicates import cpu_limits
from run import FASTPATH, LANES, STOCK, matrix, phase, seed


RATES = {
    'stock_index': (8, 12, 16, 20, 24),
    'fastpath_native': (32, 48, 64, 96, 128),
}
LAYOUTS = ((2, 4),)


def score(lanes, deadline_ms):
    """Count expired slots and completions past the deadline against all scheduled work."""
    result = {}
    for name, lane in lanes.items():
        slots = [slot for slot, _, _ in lane['samples']]
        if (slots != sorted(set(slots)) or len(slots) != lane['completed']
                or lane['missed'] + len(slots) != lane['offered']
                or not all(0 <= slot < lane['offered'] for slot in slots)):
            raise ValueError(f'Invalid scheduled-slot ledger for {name}')
        result[name] = sum(elapsed <= deadline_ms for _, elapsed, _ in lane['samples'])
    return result


def compare(args, lab, env, unused_key, cmd, sql, stock, driver):
    keys, expected, targets = seed(lab, env, cmd, sql, args.rig)
    slots = max(max(values) for values in RATES.values()) * args.seconds // len(LANES)
    if len(targets) < slots and not args.smoke:
        targets = sql('seed', f"SELECT id FROM alerts WHERE customer='ops' ORDER BY id LIMIT {slots}").splitlines()
    if len(targets) < slots and not args.smoke:
        raise ValueError('Insufficient distinct synthetic targets for the ACK lane')
    with (lab / 'conf.py').open('a') as config:
        config.write("\nFASTPATH_PAIRED_COUNTS = os.environ.get('PAIR_COUNTS') == 'on'\n")
    os.environ['CHECK_LEGACY_TOTALS'] = str(args.rows)
    runs = []
    # Interleave the two products and rotate worker shapes across increasing
    # rates. The second fresh runner executes the exact sequence in reverse.
    schedule = []
    for index in range(1 if args.smoke else len(RATES['stock_index'])):
        for offset in range(len(LAYOUTS)):
            workers, threads = LAYOUTS[(index + offset) % len(LAYOUTS)]
            for arm in RATES:
                rate = 32 if args.smoke else RATES[arm][index]
                schedule.append((arm, workers, threads, rate))
    if args.order == 'reverse':
        schedule.reverse()
    # Each runner exercises both orders. This separates machine differences
    # from a possible advantage of executing after other phases.
    per_cycle = len(schedule)
    if not args.smoke:
        schedule += list(reversed(schedule))
    filesystem = prepare(lab, cmd, sql)
    cycles = []
    for rep, (arm, workers, threads, rate) in enumerate(schedule):
        if rep % per_cycle == 0:
            label = f'cycle-{rep // per_cycle + 1}'
            before = durable_commits(lab, env, label+'-before')
            measured = {'number': rep // per_cycle + 1, 'commit_before': before,
                        'host_before': checkpoint()}
            cycles.append(measured)
        current = phase(arm, rate, args.seconds, rep, lab,
                        dict(env, PAIR_COUNTS='on' if arm == 'fastpath_native' else 'off'),
                        cmd, sql, args.rig, keys, expected, targets,
                        pilot_layout=True, processes=workers, threads=threads, monitor=True)
        lanes = current['lanes']
        if (set(lanes) != set(LANES) or current['verified_ack_histories'] != lanes['ack_readback']['completed']
                or current['verified_sender_receipts'] != sum(lanes[k]['completed'] for k in LANES if k.startswith('sender'))
                or sum(lane['offered'] for lane in lanes.values()) != rate * args.seconds):
            raise ValueError('The HTTP or database reconciliation did not account for all scheduled lanes')
        current.update(cycle=rep // per_cycle + 1, workers=workers, threads=threads,
                       within_deadline={str(ms):score(lanes,ms) for ms in (50, 100, 250, 500)})
        runs.append(current)
        if (rep+1) % per_cycle == 0:
            measured['host_after'] = checkpoint()
            measured['commit_after'] = durable_commits(lab, env, label+'-after')
        print(f'Checked {arm} {workers}x{threads} at {rate} offers/s', file=sys.stderr, flush=True)
    wheels = {}
    for arm in ('stock', 'fastpath'):
        wheel, = (args.rig/arm/'wheels').glob('*.whl')
        wheels[arm] = {'name':wheel.name, 'sha256':sha256(wheel.read_bytes()).hexdigest()}
    return {'driver':driver, 'stock':stock, 'fastpath':FASTPATH, 'wheels':wheels, 'system':cpu_limits(),
            'postgres':cmd('postgres','--version'), 'rows':args.rows, 'seconds':args.seconds,
            'order':args.order, 'pg_filesystem':filesystem, 'cycles':cycles, 'lanes':list(LANES), 'rates':RATES, 'results':runs}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    parser.add_argument('--rig', required=True, type=Path)
    parser.add_argument('--order', choices=('forward', 'reverse'), required=True)
    parser.add_argument('--smoke', action='store_true')
    args = parser.parse_args()
    args.rows, args.seconds = (1000, 4) if args.smoke else (100000, 120)
    with TemporaryDirectory(prefix='fp-deadline-') as tmp:
        print(json.dumps(matrix(Path(tmp), args, experiment=lambda *values:compare(args,*values),
                                baseline=STOCK), separators=(',',':')))
