"""Measure scoped operator substring reads and their index maintenance on private PostgreSQL."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

# Worker processes run with -I; explicitly import only the sibling harness.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from queue_index_trial import expected_id

BASE_TERMS = ('x', 'xy', 'xyl', 'xylophone', 'absent')
FIELDS = ('resource', 'event', 'service')
SIDE_FILTER = ("EXISTS (SELECT 1 FROM trial_service AS member WHERE member.alert_id=alerts.id "
               "AND member.label ILIKE %(_queue_service_pattern)s ESCAPE '!')")


def label(i):
    n = i % 100
    return 'XYLoPhone' if n < 2 else 'xyLam' if n < 7 else 'xyNN' if n < 22 else 'xRay' if n < 42 else 'plain'


def values(field, i):
    suffix = label(i)
    if field == 'service':
        labels = [suffix, 'ops']
        if i % 100 == 48:
            # Contains x and ylophone in adjacent array members, and literal wildcard punctuation.
            labels += ['x', 'ylophone', 'disk%_queue', 'ops']
        return labels
    return [field + '-' + str(i) + '-' + suffix]


def worker(source, count, indexed, samples):
    sys.path.insert(0, str(source))
    import alerta
    from alerta.app import db
    from alerta.fastpath import create_app
    from alerta.views.queue import SERVICE_SUBSTRING_SQL, _filtered_query
    from flask import g
    from werkzeug.datastructures import MultiDict
    if Path(alerta.__file__).resolve().parent != source / 'alerta':
        raise RuntimeError('Unexpected application source')
    app = create_app({'CUSTOMER_VIEWS': True})
    cases = {}
    with app.test_request_context('/'):
        g.customers = ['west']
        with db.get_db().cursor() as cur:
            for field in FIELDS:
                for term in BASE_TERMS + (('%_',) if field == 'service' else ()):
                    name = f'{field}:{term}'
                    search = MultiDict({'q': field + ':' + term}) if field != 'service' else MultiDict()
                    picker = {'service-contains': [term]} if field == 'service' else {}
                    query = _filtered_query(search, picker, '2026-01-01T00:00:00.000000Z')
                    with patch.object(db, '_select_rows', return_value=[]) as captured:
                        db.get_operator_queue(query, limit=11)
                    sql, bindings = captured.call_args.args
                    if indexed and field == 'service':
                        if sql.count(SERVICE_SUBSTRING_SQL) != 1:
                            raise RuntimeError('Unrecognized service predicate')
                        sql = sql.replace(SERVICE_SUBSTRING_SQL, SIDE_FILTER)
                    # Fixture IDs are deterministic and receipt order decreases with i.
                    want = [i for i in range(count - count % 2, 0, -2)
                            if any(term in v.lower() for v in values(field, i))]
                    cases[name] = (sql, bindings, [expected_id('pool-', i) for i in want[:11]], len(want))
                    # Reconcile the full set once, beyond the first page. Split the ID stream
                    # into 4096-row chunks to bound client memory for common 1-letter queries.
                    full = "SELECT alerts.id FROM alerts WHERE " + query.where
                    if indexed and field == 'service':
                        full = full.replace(SERVICE_SUBSTRING_SQL, SIDE_FILTER)
                    cur.execute(full + ' ORDER BY last_receive_time DESC, id DESC', bindings)
                    for start in range(0, len(want), 4096):
                        batch = cur.fetchmany(min(4096, len(want) - start))
                        if [r.id for r in batch] != [expected_id('pool-', i) for i in want[start:start + 4096]]:
                            raise RuntimeError('Substring result ID mismatch')
                    if cur.fetchone():
                        raise RuntimeError('Unexpected additional substring match')
            results = {name: {'matched': data[3], 'sql_ms': []} for name, data in cases.items()}
            names = list(cases)
            for rep in range(samples + 1):
                offset = rep % len(names)
                for name in names[offset:] + names[:offset]:
                    statement, bindings, wanted, _ = cases[name]
                    start = perf_counter()
                    cur.execute(statement, bindings)
                    rows = cur.fetchall()
                    elapsed = (perf_counter() - start) * 1000
                    if [r.id for r in rows] != wanted or any(r.customer != 'west' for r in rows):
                        raise RuntimeError('Incorrect scoped page')
                    if rep:
                        results[name]['sql_ms'].append(round(elapsed, 3))
            for name, (statement, bindings, _, _) in cases.items():
                cur.execute('EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ' + statement, bindings)
                plan = cur.fetchone()[0][0]
                def indexes(node):
                    result = [node['Index Name']] if 'Index Name' in node else []
                    for child in node.get('Plans', []):
                        result += indexes(child)
                    return result
                results[name].update(median_ms=median(results[name]['sql_ms']), indexes=indexes(plan['Plan']),
                                     shared_hit_blocks=plan['Plan']['Shared Hit Blocks'],
                                     shared_read_blocks=plan['Plan']['Shared Read Blocks'])
    return results


SIDE_DDL = """
CREATE TABLE trial_service(alert_id text REFERENCES alerts(id) ON DELETE CASCADE,
                           label text NOT NULL, PRIMARY KEY(alert_id,label));
INSERT INTO trial_service SELECT DISTINCT id, unnest(service) FROM alerts;
CREATE INDEX trial_service_trgm ON trial_service USING gin(label gin_trgm_ops);
CREATE FUNCTION trial_refresh_services() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.service IS NOT DISTINCT FROM NEW.service THEN RETURN NEW; END IF;
    DELETE FROM trial_service WHERE alert_id=NEW.id;
    INSERT INTO trial_service SELECT DISTINCT NEW.id, item FROM unnest(NEW.service) item
       WHERE item IS NOT NULL;
    RETURN NEW;
END;
$$;
CREATE TRIGGER trial_service_change AFTER INSERT OR UPDATE OF service ON alerts
FOR EACH ROW EXECUTE FUNCTION trial_refresh_services();
ANALYZE trial_service;
"""


def run(args):
    import psycopg2
    from pool_matrix import matrix, db_url
    def experiment(lab, env, key, cmd, sql, baseline, source):
        sql('seed', """WITH v AS (
          SELECT id, substring(resource from 6)::int AS i FROM alerts
        ), names AS (
          SELECT *, CASE WHEN i%100<2 THEN 'XYLoPhone' WHEN i%100<7 THEN 'xyLam'
                      WHEN i%100<22 THEN 'xyNN' WHEN i%100<42 THEN 'xRay' ELSE 'plain' END AS label FROM v
        ) UPDATE alerts a SET customer=CASE WHEN i%2=0 THEN 'west' ELSE 'east' END,
          resource='resource-'||i||'-'||label, event='event-'||i||'-'||label,
          service=CASE WHEN i%100=48 THEN ARRAY[label,'ops','x','ylophone','disk%_queue','ops']
                       ELSE ARRAY[label,'ops'] END FROM names WHERE a.id=names.id""")
        sql('seed','VACUUM ANALYZE alerts')
        arms = {}
        for indexed in (False, True):
            name = 'indexed' if indexed else 'seed'
            dbname = 'substring_trial'
            cmd('createdb', '-T', 'seed', dbname)
            try:
                if indexed:
                    sql(dbname, "CREATE EXTENSION pg_trgm; CREATE INDEX trial_resource_trgm ON alerts "
                                "USING gin(resource gin_trgm_ops); CREATE INDEX trial_event_trgm ON alerts "
                                "USING gin(event gin_trgm_ops);" + SIDE_DDL)
                uri = db_url(dbname, lab)
                child = subprocess.run([sys.executable, '-I', '-B', str(Path(__file__).resolve()), '--worker',
                                        str(lab / 'candidate'), str(args.rows), str(int(indexed)), str(args.samples)],
                                       cwd=lab, env=dict(env, DATABASE_URL=uri), stdout=subprocess.PIPE, text=True, check=True)
                reads = json.loads(child.stdout)
                sizes = json.loads(sql(dbname, """SELECT coalesce(jsonb_object_agg(relname,pg_relation_size(oid)), '{}')
                    FROM pg_class WHERE relname LIKE 'trial_%' AND relkind IN ('r','i')"""))
                with closing(psycopg2.connect(uri, user=env['PGUSER'], password=env['PGPASSWORD'])) as conn, conn.cursor() as cur:
                    conn.autocommit = True
                    cur.execute('CHECKPOINT')
                    cur.execute('SELECT pg_current_wal_insert_lsn()')
                    before = cur.fetchone()[0]
                    writes = [expected_id('pool-', i * args.rows // 256) for i in range(1, 257)]
                    start = perf_counter()
                    cur.execute("UPDATE alerts SET resource=resource||'-v2', event=event||'-v2', "
                                "service=array_append(service,'delta'), duplicate_count=duplicate_count+1 WHERE id=ANY(%s)",
                                (writes,))
                    write_ms = (perf_counter() - start) * 1000
                    if cur.rowcount != 256:
                        raise RuntimeError('Write count mismatch')
                    cur.execute('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)', (before,))
                    wal = int(cur.fetchone()[0])
                    if indexed and sql(dbname,"SELECT count(*) FROM trial_service WHERE label='delta'") != '256':
                        raise RuntimeError('Service index and alert state differ')
                arms[name] = {'reads': reads, 'write_ms': round(write_ms, 3), 'write_wal_bytes': wal, 'relations_bytes': sizes}
            finally:
                cmd('dropdb', dbname)
        return {'source': source, 'rows': args.rows, 'samples': args.samples, 'postgres': cmd('postgres','--version'),
                'write_rows': 256, 'arms': arms}
    with TemporaryDirectory(prefix='fp-sub-') as lab:
        print(json.dumps(matrix(Path(lab), args, experiment=experiment), separators=(',', ':')))


if __name__ == '__main__':
    if len(sys.argv) == 6 and sys.argv[1] == '--worker':
        print(json.dumps(worker(Path(sys.argv[2]).resolve(), int(sys.argv[3]), bool(int(sys.argv[4])), int(sys.argv[5]))))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument('--disposable-local', action='store_true', required=True)
        parser.add_argument('--rows', type=int, choices=(1000, 100000), default=100000)
        parser.add_argument('--samples', type=int, choices=(4, 8, 16), default=8)
        run(parser.parse_args())
