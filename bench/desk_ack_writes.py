"""Measure operator tail latency and PostgreSQL row updates with the ACK metadata switch."""

import argparse
from functools import partial
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from bulk_worker import celery_worker, worker_lab
from bulk_worker_load import prepare_load_fixture, run_loaded_desk
from pool_matrix import matrix


CONTROL = 'a1a117d25b4114da342498ea1ed03075ecad14e8'


def alert_updates(sql, name):
    return int(sql(name, "SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname='alerts'"))


def compare_writes(lab, env, seed_key, cmd, sql, baseline, head, *, pool_size):
    with (lab / 'conf.py').open('a') as conf:
        conf.write("\nFASTPATH_SKIP_UNCHANGED_ACTION_METADATA = os.environ.get('LAB_SKIP_ACK_METADATA') == '1'\n")
    results = []
    source = lab / 'candidate'
    for index, skip in enumerate((False, True, True, False)):
        name = f'ack_writes_{index}'
        app_settings = dict(env, LAB_SKIP_ACK_METADATA=str(int(skip)))
        # Keep the worker's direct connection and the ID-selection strategy fixed.
        with worker_lab(lab, app_settings, cmd, name, source, batches=True,
                        api_pool_size=pool_size) as (port, key, jobs, app_env):
            prepare_load_fixture(sql, name)
            sql(name, "UPDATE alerts SET tags=CASE split_part(resource,'-',2)::integer % 3 "
                "WHEN 0 THEN ARRAY[]::text[] WHEN 1 THEN ARRAY['desk'] ELSE ARRAY['desk','west-zone'] END, "
                "attributes=jsonb_build_object('routing',jsonb_build_object('active',true,'weight',2)) "
                "WHERE customer='west' AND event IN ('LoadBulk','LoadDesk')")
            sql(name, 'VACUUM ANALYZE alerts')
            with celery_worker(lab, app_env, source):
                sql(name, 'CHECKPOINT')
                before = alert_updates(sql, name)
                lsn = sql(name, 'SELECT pg_current_wal_insert_lsn()')
                outcome = run_loaded_desk(port, key, sql, name, idle_first=index < 2)
                wal_bytes = int(sql(name, f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '{lsn}')"))
        # Both application processes have exited and flushed their local statistics.
        updates = alert_updates(sql, name) - before
        verified = outcome['verified_rows']
        if updates < verified['desk_acked'] + 2 * verified['bulk_acked']:
            raise RuntimeError('PostgreSQL counters undercount the required action and status writes')
        results.append(dict(skip_unchanged_metadata=skip, alert_updates=updates, cluster_wal_bytes=wal_bytes,
                            observations=outcome))
    return dict(source=head, postgres=cmd('postgres', '--version'), api_pool_size=pool_size,
                api_threads=4, worker_pool_size=0, solo_workers=1, id_batches=True, results=results)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    parser.add_argument('--api-pool-size', choices=(0, 4), type=int, default=4)
    args = parser.parse_args()
    args.rows = 12
    with TemporaryDirectory(prefix='fp-ack-') as directory:
        report = matrix(Path(directory), args, experiment=partial(compare_writes, pool_size=args.api_pool_size),
                        baseline=CONTROL)
        print(json.dumps(report, indent=2))
