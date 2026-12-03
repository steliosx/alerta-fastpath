"""Compare two installed Fastpath versions with identical PostgreSQL queries and indexes."""
import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from indexed_history_product import http, prepare, start

BEFORE = 'b8bd741adaecc9a5a2874ee0d7c83933a8f73173'
AFTER = '5f786bb0cd919f035605cab291843952f4aef1bd'


def check(lab, reverse_workers):
    changed = subprocess.check_output(
        ['git', '-C', http.ROOT, 'diff', '--name-only', BEFORE, AFTER, '--', 'alerta'], text=True)
    if set(changed.splitlines()) != {'alerta/utils/format.py', 'alerta/utils/response.py'}:
        raise RuntimeError('Both arms must use identical database and route implementations.')

    before_build = lab / 'baseline'
    before_build.mkdir()
    baseline_wheel, _, _ = prepare(before_build, BEFORE, False)
    candidate_wheel, queries, _ = prepare(lab, AFTER, False)
    # prepare exports two instances of the same wheel. Replace the control
    # with the separately verified control build before starting the workers.
    (lab / 'shipped').rename(lab / 'unused-candidate')
    (before_build / 'shipped').rename(lab / 'shipped')
    migration = lab / 'shipped/alerta/sql/indexed_history.sql'
    if migration.read_bytes() != (lab / 'projected/alerta/sql/indexed_history.sql').read_bytes():
        raise AssertionError('Migrations differ')
    samples = {}
    with http.cluster(lab) as (env, sql, version):
        keys = http.create_keys(lab, env)
        sql(http.unique_fixture(100000))
        sql(migration.read_text())
        sql('VACUUM ANALYZE alerts')
        with ExitStack() as stack:
            order = list(reversed(http.ARMS)) if reverse_workers else list(http.ARMS)
            ports = {arm: stack.enter_context(start(arm, lab, env, keys['admin'], active=True))
                     for arm in order}
            samples = http.measure(ports, keys, sql, queries, 120, drops_array=False)
    return {'before': BEFORE, 'after': AFTER, 'baseline_wheel_sha256': baseline_wheel,
            'candidate_wheel_sha256': candidate_wheel, 'migration_sha256': hashlib.sha256(migration.read_bytes()).hexdigest(),
            'harness': http.resolve_commit('HEAD'), 'postgres': version, 'rows': 100000, 'pairs': 120,
            'arms': {'shipped': 'baseline indexed Fastpath', 'projected': 'candidate indexed Fastpath'},
            'worker_start_order': order, 'cases': samples}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reverse-workers', action='store_true')
    args = parser.parse_args()
    with TemporaryDirectory(prefix='fp-response-pairs-') as temp:
        print(json.dumps(check(Path(temp), args.reverse_workers)))
