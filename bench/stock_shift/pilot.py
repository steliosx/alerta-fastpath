"""Measure a tuned stock installation against the integrated Fastpath wheel at matched budgets."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))
from duplicates import cpu_limits
from run import FASTPATH, STOCK, matrix, phase, seed


# All tuned layouts have identical physical indexes, including on stock Alerta.
# The slim endpoint is deliberately isolated from the unchanged public-API arms.
PROFILES = (
    ('stock_original', 'stock', False, False),
    ('stock_indexed_direct', 'stock_index', True, False),
    ('stock_indexed_pgbouncer', 'stock_pgb', True, False),
    ('fastpath_indexed_direct', 'fastpath_direct', True, False),
    ('fastpath_indexed_pgbouncer', 'fastpath_pgb', True, False),
    ('fastpath_indexed_native', 'fastpath_native', True, False),
    ('fastpath_indexed_native_counts', 'fastpath_native', True, True),
    ('fastpath_slim_queue', 'fastpath_queue', True, False),
)


def run(args, lab, env, admin, cmd, sql, stock, driver):
    keys, expected, targets = seed(lab, env, cmd, sql, args.rig)
    with (lab/'conf.py').open('a') as cfg:
        cfg.write("\nFASTPATH_PAIRED_COUNTS = os.environ.get('PAIR_COUNTS') == 'on'\n")
    os.environ['CHECK_LEGACY_TOTALS'] = str(args.rows)
    observations = []
    for rep in range(1 if args.smoke else 2):
        for rate in ((32,) if args.smoke else ((96,160) if rep == 0 else (160,96))):
            for profile, arm, indexed, paired in (PROFILES if rep == 0 else reversed(PROFILES)):
                data = phase(arm, rate, args.seconds, rep, lab, dict(env, PAIR_COUNTS='on' if paired else 'off'),
                             cmd, sql, args.rig, keys, expected, targets,
                             pilot_layout=indexed, processes=2, threads=4, monitor=True)
                data.update(profile=profile, identical_tuned_layout=indexed, paired_counts=paired)
                observations.append(data)
                print(f'Checked {profile} at {rate}/s, repeat {rep+1}', file=sys.stderr, flush=True)
    wheels = {}
    for kind in ('fastpath', 'stock'):
        wheel, = (args.rig/kind/'wheels').glob('*.whl')
        wheels[kind] = {'name': wheel.name, 'sha256': sha256(wheel.read_bytes()).hexdigest()}
    return dict(driver=driver, fastpath=FASTPATH, stock=stock, wheels=wheels, system=cpu_limits(),
                phase_seconds=args.seconds, workers=2, threads_per_worker=4, native_slots_per_worker=4,
                pgbouncer_server_cap=8, rows=args.rows, postgres=cmd('postgres','--version'), results=observations)


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    parser.add_argument('--rig', required=True, type=Path)
    parser.add_argument('--smoke', action='store_true')
    args=parser.parse_args()
    args.rows,args.seconds=(1000,3) if args.smoke else (100000,30)
    with TemporaryDirectory(prefix='fp-pilot-stock-') as directory:
        print(json.dumps(matrix(Path(directory),args,experiment=lambda *a:run(args,*a),baseline=STOCK),separators=(',',':')))
