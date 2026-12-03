"""Optional sparse prefix-index experiment. Only creates private, disposable PostgreSQL databases."""
import argparse
from contextlib import closing
import json
from pathlib import Path
from statistics import median
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

if __package__:
    from . import ack_metadata_scale as base
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import ack_metadata_scale as base


OLD = 'id LIKE $2 AND id <> $1'
CONTINUATION = 'pg_catalog.length(id) > 36 AND pg_catalog.left(id, 36) = $1 AND ' + OLD
INDEX = """CREATE INDEX lab_id_continuation ON alerts (pg_catalog.left(id, 36))
           WHERE pg_catalog.length(id) > 36"""
# Prove the *resolved column* for this statement. Database default locale is
# insufficient. Missing catalog fields on older versions and custom types fall back.
PROOF = """COALESCE((
    SELECT a.atttypid = 'pg_catalog.text'::pg_catalog.regtype AND NOT a.attisdropped
       AND c.relkind = 'r' AND NOT c.relhassubclass
       AND (pg_catalog.to_jsonb(k)->>'collisdeterministic')::boolean IS TRUE
       AND (pg_catalog.current_schemas(true))[1] = 'pg_catalog'
      FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
      JOIN pg_catalog.pg_collation k ON k.oid = a.attcollation
     WHERE a.attrelid = pg_catalog.to_regclass('alerts') AND a.attname = 'id'
),false)"""
TREATMENTS = {'primary_only': None, 'full_pattern': base.OPTIONAL_INDEX, 'sparse': INDEX}
REPEATS = 24
UNICODE_SUFFIXES = ('é', 'e\u0301', '雪', '🌐', '%_\\')


def statements(raw):
    compiled = base.qualify_statements(raw)
    original = compiled['guard']
    anti = 'NOT EXISTS (SELECT 1 FROM alerts WHERE ' + OLD + ')'
    if original.count(anti) != 1:
        raise ValueError('The captured cross-customer exclusion changed')
    sparse = anti.replace(OLD, CONTINUATION)
    return {
        'stock_guard': original,
        'sparse_raw': original.replace(anti, sparse),
        'catalog_guarded': original.replace(anti, f'CASE WHEN {PROOF} THEN {sparse} ELSE {anti} END'),
        'legacy_rows': compiled['legacy_read'],
        'sparse_rows': 'SELECT id, tags, attributes FROM alerts WHERE id=$1 OR (' + CONTINUATION + ')',
    }


def extra_seed(cur, rows, extra_per_thousand):
    prefix = base.row_id(7)
    for tail in UNICODE_SUFFIXES:
        base.insert_legacy(cur, prefix + tail)
    # Same first 35 characters, opposite last digit. This row is unrelated.
    neighbor = prefix[:-1] + ('0' if prefix[-1] != '0' else '1')
    base.insert_legacy(cur, neighbor + '長')
    # Add unrelated longer IDs at a chosen density without changing a named fixture.
    cur.execute('''INSERT INTO alerts(id,resource,event,customer,tags,attributes)
                   SELECT md5('sparse-id-density-'||i)::uuid::text||'-extra', 'density','Ignored','other','{}','{}'
                   FROM generate_series(1,%s) i''', (rows * extra_per_thousand // 1000,))
    cur.execute('VACUUM ANALYZE alerts')


def prepare(cur, variants):
    for name, query in variants.items():
        cur.execute(f'PREPARE {name}{base.ARG_TYPES} AS {query}')


def check(cur, variants):
    fixture = dict(base.scenarios())
    prefix = base.row_id(7)
    fixture['foreign_unicode_continuations'] = (base.params(prefix), False, [prefix, *(prefix + s for s in UNICODE_SUFFIXES)])
    prepare(cur, variants)
    results, previous = {}, {}
    for mode in base.MODES:
        cur.execute('SET plan_cache_mode = ' + mode)
        cases = {}
        for label, (args, expected, ids) in fixture.items():
            for name in ('legacy_rows', 'sparse_rows'):
                rows = sorted(r[0] for r in base.execute(cur, name, args))
                if rows != sorted(ids):
                    raise RuntimeError(f'{label}/{name}: legacy row set differs')
            plans = {}
            for name in ('stock_guard', 'sparse_raw', 'catalog_guarded'):
                if base.execute(cur, name, args) != ([(1,)] if expected else []):
                    raise RuntimeError(f'{label}/{name}: unexpected eligibility')
                if label in ('eligible', 'cross_tenant_prefix', 'foreign_unicode_continuations', 'missing'):
                    captured = base.execute(cur, name, args, 'EXPLAIN (ANALYZE,BUFFERS,TIMING OFF,FORMAT JSON) ')
                    facts = base.plan_facts(captured)
                    facts['execution_ms'] = captured[0][0][0]['Execution Time']
                    plans[name] = facts
            cases[label] = {'eligible': expected, 'matched_ids': ids, 'plans': plans}
        cur.execute('SELECT name,generic_plans,custom_plans FROM pg_prepared_statements WHERE name=ANY(%s)',
                    (list(variants),))
        uses = {name: {'generic': generic, 'custom': custom} for name, generic, custom in cur.fetchall()}
        base.verify_mode(mode, uses, previous, variants)
        previous = uses
        results[mode] = {'scenarios': cases, 'cumulative_executions': uses}
    cur.execute('DEALLOCATE ALL')
    cur.execute('RESET plan_cache_mode')
    return results


def index_sizes(cur):
    cur.execute("""SELECT indexrelid::regclass::text, pg_relation_size(indexrelid)
                   FROM pg_index WHERE indrelid='alerts'::regclass ORDER BY 1""")
    return dict(cur.fetchall())


def write_costs(cur):
    # Compare the same one-statement commits on separately cloned heaps. Each
    # source ID is distinct. Re-read WAL position outside the timed command.
    insert = "INSERT INTO alerts(id,resource,event,tags,attributes) VALUES(%s,'bench','Alias','{}','{}')"
    update = 'UPDATE alerts SET duplicate_count=COALESCE(duplicate_count,0)+1 WHERE id=%s'
    remove = 'DELETE FROM alerts WHERE id=%s'
    rename = 'UPDATE alerts SET id=%s WHERE id=%s'
    canonical = [base.row_id(-i) for i in range(1, REPEATS + 1)]
    long_ids = [base.row_id(-i - 100) + '-continuation' for i in range(1, REPEATS + 1)]
    promoted = [key + '𐀀' for key in canonical]
    cases = (
        ('insert_uuid', insert, [(k,) for k in canonical]),
        ('insert_continuation', insert, [(k,) for k in long_ids]),
        ('ordinary_update_uuid', update, [(k,) for k in canonical]),
        ('ordinary_update_continuation', update, [(k,) for k in long_ids]),
        ('rename_uuid_long', rename, list(zip(promoted, canonical))),
        ('rename_long_uuid', rename, list(zip(canonical, promoted))),
        ('delete_uuid', remove, [(k,) for k in canonical]),
        ('delete_continuation', remove, [(k,) for k in long_ids]),
    )
    def counters():
        cur.execute('SELECT pg_stat_force_next_flush()')
        cur.execute("SELECT n_tup_upd,n_tup_hot_upd FROM pg_stat_user_tables WHERE relid='alerts'::regclass")
        return cur.fetchone()
    groups = {}
    for name, statement, args in cases:
        before = counters()
        wal, elapsed = [], []
        for values in args:
            cur.execute('SELECT pg_current_wal_insert_lsn()::text')
            lsn = cur.fetchone()[0]
            start = time.perf_counter_ns()
            cur.execute(statement, values)
            elapsed.append((time.perf_counter_ns() - start) / 1_000_000)
            if cur.rowcount != 1:
                raise RuntimeError(f'{name}: expected one modified row')
            cur.execute('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), %s)::bigint', (lsn,))
            wal.append(cur.fetchone()[0])
        after = counters()
        groups[name] = {'commits': len(wal), 'wal_total': sum(wal), 'wal_median': median(wal),
                        'wal_bytes': wal, 'client_commit_ms': elapsed, 'median_commit_ms': median(elapsed),
                        'updates': after[0]-before[0], 'hot_updates': after[1]-before[1]}
    return groups


def custom_columns(cur, variants):
    # This collation genuinely recognizes a shorter alias: the UUID's four
    # hyphens compare as ignorable, then the trailing z matches %. It remains
    # a different PK value under this collation. Both tenants are intentional.
    cur.execute("CREATE SCHEMA lab_custom")
    cur.execute("SET search_path = lab_custom,public")
    cur.execute("""CREATE COLLATION lab_ignore_punct
                   (provider = icu, locale = 'und-u-ka-shifted-ks-level1', deterministic = false)""")
    cur.execute("""CREATE TABLE alerts(id text COLLATE lab_ignore_punct PRIMARY KEY,
                   resource text, event text, customer text, tags text[], attributes jsonb)""")
    canonical = base.row_id(1)
    alias = canonical.replace('-', '') + 'z'
    cur.execute("INSERT INTO alerts VALUES(%s,'original','A',NULL,'{}','{}')", (canonical,))
    base.insert_legacy(cur, alias)
    cur.execute('SELECT ' + PROOF)
    if cur.fetchone() != (False,):
        raise RuntimeError('The nondeterministic column was admitted')
    prepare(cur, variants)
    observations = {}
    args = base.params(canonical)
    for mode in base.MODES:
        cur.execute('SET plan_cache_mode = ' + mode)
        ids = sorted(row[0] for row in base.execute(cur, 'legacy_rows', args))
        if ids != sorted([canonical, alias]):
            raise RuntimeError('The nondeterministic fixture did not exhibit its expected ICU LIKE match')
        outcomes = {name: bool(base.execute(cur, name, args)) for name in ('stock_guard', 'sparse_raw', 'catalog_guarded')}
        if outcomes != {'stock_guard': False, 'sparse_raw': True, 'catalog_guarded': False}:
            raise RuntimeError(f'{mode}: failed nondeterministic fallback')
        observations[mode] = {'legacy_matches': ids, 'eligibility': outcomes}
    cur.execute('DEALLOCATE ALL')
    cur.execute('RESET plan_cache_mode')
    # Plain database-default text is required even if a site-defined domain
    # would often behave alike. Unknown relations/types must use legacy SQL.
    cur.execute('ALTER TABLE alerts RENAME TO original_alerts')
    cur.execute('CREATE DOMAIN lab_id AS text')
    cur.execute('CREATE TABLE alerts(id lab_id)')
    cur.execute('SELECT ' + PROOF)
    if cur.fetchone() != (False,):
        raise RuntimeError('The custom ID domain was admitted')
    cur.execute('RESET search_path')
    return {'database_default_deterministic': True, 'column_deterministic': False, 'domain_fallback': True,
            'shorter_alias_length': len(alias), 'modes': observations}


def run(args):
    import psycopg2
    def experiment(lab, env, key, cmd, sql, baseline, head):
        src = lab / 'baseline'
        output = subprocess.check_output([sys.executable, '-I', '-B', base.__file__, '--capture', str(src)], text=True)
        variants = statements(json.loads(output))
        schema = (src / 'alerta/sql/schema.sql').read_text()
        def connect(db):
            conn = psycopg2.connect(dbname=db, host=env['PGHOST'], port=env['PGPORT'], user=env['PGUSER'],
                                    password=env['PGPASSWORD'], options='-c statement_timeout=60000 -c lock_timeout=2000')
            conn.autocommit = True
            return conn
        locales = {}
        for label in args.collations:
            cmd('createdb', '--template=template0', '--encoding=UTF8', *base.COLLATIONS[label], 'ids_seed')
            try:
                with closing(connect('ids_seed')) as conn, conn.cursor() as cur:
                    base.seed(cur, args.rows, schema)
                    extra_seed(cur, args.rows, args.extra_per_thousand)
                    cur.execute('SELECT ' + PROOF)
                    if cur.fetchone() != (True,):
                        raise RuntimeError(f'{label}: the target column does not qualify')
                    cur.execute("""SELECT count(*), count(*) FILTER (WHERE pg_catalog.length(id)>36),
                        count(*) FILTER (WHERE pg_catalog.length(id)=36) FROM alerts""")
                    total, long_count, sized = cur.fetchone()
                    cur.execute("""SELECT c.collname,c.collisdeterministic,db.datlocprovider,db.datcollate,
                            COALESCE(to_jsonb(db)->>'datlocale',to_jsonb(db)->>'daticulocale'),db.datcollversion
                        FROM pg_attribute a JOIN pg_collation c ON c.oid=a.attcollation CROSS JOIN pg_database db
                        WHERE a.attrelid='alerts'::regclass AND a.attname='id' AND db.datname=current_database()""")
                    coll, determ, provider, collate, locale, version = cur.fetchone()
                    result = {'column_collation': coll, 'deterministic': determ, 'provider': provider,
                              'lc_collate': collate, 'provider_locale': locale, 'collation_version': version,
                              'alerts': total, 'id_length_36': sized, 'continuations': long_count}
                for name, ddl in TREATMENTS.items():
                    cmd('createdb', '--template=ids_seed', 'ids_arm')
                    try:
                        with closing(connect('ids_arm')) as conn, conn.cursor() as cur:
                            if ddl:
                                cur.execute(ddl)
                            cur.execute('VACUUM ANALYZE alerts')
                            cur.execute('CHECKPOINT')
                            result[name] = {'index_bytes': index_sizes(cur), 'modes': check(cur, variants),
                                            'write_costs': write_costs(cur), 'index_bytes_after_churn': index_sizes(cur)}
                    finally:
                        cmd('dropdb', 'ids_arm')
                summary = {}
                for mode in base.MODES:
                    summary[mode] = {}
                    for name in TREATMENTS:
                        arm = result[name]
                        plans = arm['modes'][mode]['scenarios']['eligible']['plans']
                        summary[mode][name] = {
                            key: {'buffers': plan['shared_hit_blocks'] + plan['shared_read_blocks'],
                                  'index_names': sorted({s['Index Name'] for s in plan['scans'] if 'Index Name' in s})}
                            for key, plan in plans.items()}
                result['eligible_summary'] = summary
                locales[label] = result
            finally:
                cmd('dropdb', 'ids_seed')
        with closing(connect('seed')) as conn, conn.cursor() as cur:
            if conn.server_version < 180000:
                raise RuntimeError('PG18+ is required to exercise nondeterministic LIKE')
            customized = custom_columns(cur, variants)
        return {'schema': 1, 'postgres': cmd('postgres','--version'), 'backend_source': baseline,
                'benchmark_source': head, 'rows': args.rows, 'extra_per_thousand': args.extra_per_thousand, 'collations': locales, 'customized_schema': customized,
                'statements': variants, 'method': 'Fresh serial clones, native PostgreSQL planner, one CHECKPOINT'
                ' per arm before samples. Full-page images are included. Commit latency includes the local'
                ' client round trip. WAL deltas are cluster-wide. No production changes.'}
    revision = subprocess.check_output(['git', '-C', base.ROOT, 'rev-parse', '--verify', args.source_commit+'^{commit}'],
                                       text=True).strip()
    with tempfile.TemporaryDirectory(prefix='fp-sparse-ids-') as lab:
        return base.matrix(Path(lab), SimpleNamespace(rows=1), experiment=experiment, baseline=revision)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    parser.add_argument('--rows', type=int, choices=(1000,100000), default=100000)
    parser.add_argument('--extra-per-thousand', type=int, choices=(0,1,10,100), default=0,
                        help='Additional unrelated longer IDs per 1,000 canonical fixture IDs')
    parser.add_argument('--source-commit', default='eb06153bb70264c6e8f3c3c205d77285c52cf374')
    parser.add_argument('--collations', nargs='+', choices=tuple(base.COLLATIONS), default=list(base.COLLATIONS))
    args = parser.parse_args()
    print(json.dumps(run(args), indent=2))


if __name__ == '__main__':
    main()
