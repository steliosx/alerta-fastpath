"""Decompose post-checkpoint and already-touched-page WAL on the same confirmed storage workload."""
import argparse
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import postgres_compression as workload
from indexed_history_product import http, prepare


def inventory(cur, first, end, wal):
    cur.execute("""SELECT resource_manager,count(*)::bigint,sum(record_length)::bigint,sum(fpi_length)::bigint
                   FROM pg_get_wal_records_info(%s,%s) GROUP BY 1 ORDER BY 1""",(first,end))
    classes = {name:{'records':n,'bytes':size,'image_bytes':fpi} for name,n,size,fpi in cur.fetchall()}
    cur.execute("""WITH blocks AS (
                SELECT b.block_fpi_length, CASE WHEN b.reldatabase<>d.oid THEN 'other database'
                    ELSE coalesce(c.relname,'unmapped') END AS rel
                FROM pg_get_wal_block_info(%s,%s,false) b JOIN pg_database d ON d.datname=current_database()
                LEFT JOIN pg_class c ON b.reldatabase=d.oid
                    AND c.oid=pg_filenode_relation(b.reltablespace,b.relfilenode)
            ) SELECT CASE WHEN rel LIKE 'pg_toast_%%_index' THEN 'TOAST index' WHEN rel LIKE 'pg_toast_%%'
                    THEN 'TOAST heap' ELSE rel END, count(*),coalesce(sum(block_fpi_length),0)::bigint
                  FROM blocks GROUP BY 1 ORDER BY 1""",(first,end))
    relations = {name:{'references':n,'image_bytes':size} for name,n,size in cur.fetchall()}
    nbytes = sum(r['bytes'] for r in classes.values())
    images = sum(r['image_bytes'] for r in classes.values())
    workload.require(0 < nbytes <= wal and sum(r['image_bytes'] for r in relations.values())==images,
                     'WAL block images did not reconcile with all records')
    return {'record_classes':classes,'block_relations':relations,'fpi_bytes':images,
            'non_fpi_record_bytes':nbytes-images,'lsn_framing_bytes':wal-nbytes}


def run(base):
    build=base/'wheel'
    build.mkdir()
    wheel,_,_=prepare(build,workload.engines.PRODUCT,False)
    migration=(build/'projected/alerta/sql/indexed_history.sql').read_text()
    cells=[]
    for i,(major,codec) in enumerate(workload.CELLS):
        depths=(1,100) if i%2==0 else (100,1)
        modes=('after_checkpoint','after_reshape') if i%2==0 else ('after_reshape','after_checkpoint')
        with TemporaryDirectory(prefix='fp-wal-codec-') as folder:
            cell=workload.cell(Path(folder),build,migration,major,codec,depths,modes)
        cells.append(cell)
        print(f'Reconciled PG{major} {codec} WAL',file=sys.stderr,flush=True)
    for depth in (1,100):
        digests={p['targets']['logical_sha256'] for c in cells for p in c['phases'] if p['depth']==depth}
        workload.require(len(digests)==1,'Changed fixture across WAL inventory arms')
    return {'harness':http.resolve_commit('HEAD'),'app':workload.engines.PRODUCT,'wheel_sha256':wheel,
            'targets_per_phase':workload.TARGETS,'linux_ticks_per_second':os.sysconf('SC_CLK_TCK'),'cells':cells}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.parse_args()
    with TemporaryDirectory(prefix='fp-codec-wal-build-') as folder:
        print(json.dumps(run(Path(folder)),separators=(',',':')))
