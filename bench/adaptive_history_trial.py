"""Measure an adaptive parent bound for the PostgreSQL history feed in private disposable clones."""
import argparse
import json
from pathlib import Path
from statistics import median
import subprocess
import sys
import tempfile

if __package__:
    from . import history_trial as prior
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import history_trial as prior


DATABASES = ('flat', 'pr13', 'peaks')
FORMS = {'flat': 'flat', 'pr13': 'pr13', 'indexed_k': 'peaks', 'adaptive': 'peaks'}
PAGES = prior.PAGES
LIMIT = prior.HISTORY_LIMIT
PEAK = 'lab_parent_peak(history)'
RANK = '(item).update_time DESC NULLS FIRST, parent_id, pos'
META = prior.ALERT_FIELDS
ITEM_FIELDS = prior.entry_fields('(r.item)')
ENTRY = 'ROW(' + prior.entry_fields('h') + ')::history'
PEAK_SCHEMA = f"""
CREATE FUNCTION lab_parent_peak(history[]) RETURNS timestamp[]
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT max(ARRAY[h.update_time]) FROM unnest($1[1:{LIMIT}]) h $$;
CREATE INDEX lab_parent_peak_all ON alerts ({PEAK} DESC, id) WHERE {PEAK} IS NOT NULL;
CREATE INDEX lab_parent_peak_tenant ON alerts (customer, {PEAK} DESC, id) WHERE {PEAK} IS NOT NULL;
"""

# NULL-time, genuine infinities, repeated occurrence IDs and wide ties include
# offsets starting within a timestamp tie and pages past the end of a group.
EDGES = f"""
UPDATE alerts SET resource = 'wide-tie', event = 'TieParent-' || id,
  history = ARRAY(SELECT ROW('repeat', 'Tie', 'major', 'open', j::text, 'tie', 'status',
                      CASE WHEN j < 61 THEN NULL WHEN j < 71 THEN 'infinity'::timestamp
                           WHEN j < 81 THEN '-infinity'::timestamp ELSE timestamp '2025-01-01' END,
                      NULL, NULL)::history FROM generate_series(1,101) j ORDER BY j)
 WHERE resource IN (SELECT 'node-' || i FROM generate_series(1,30) i);
UPDATE alerts SET resource = 'equal-bound', event = 'BoundParent-' || id,
  history = ARRAY[ROW('repeat','Tie','major','open','one','tie','status',
                                  'infinity'::timestamp,NULL,NULL)::history]
 WHERE resource IN (SELECT 'node-' || i FROM generate_series(31,90) i);
UPDATE alerts SET history = ARRAY[NULL::history] WHERE resource = 'node-93';
UPDATE alerts SET history = NULL WHERE resource = 'node-94';
UPDATE alerts SET history = ARRAY[]::history[] WHERE resource = 'node-95';
UPDATE alerts SET history = array_fill(ROW('repeat','Bounds','major','open','one','x','status',
                                    'infinity'::timestamp,NULL,NULL)::history, ARRAY[5], ARRAY[-1])
 WHERE resource = 'node-96';
UPDATE alerts SET history = ARRAY[ARRAY[ROW('repeat','Nested','major','open','one','x','status',
                                    '-infinity'::timestamp,NULL,NULL)::history, NULL::history]]
 WHERE resource = 'node-97';
UPDATE alerts SET history = ARRAY(SELECT ROW('repeat','Depth','major','open',j::text,'x','status',
      CASE WHEN j = {LIMIT + 1} THEN NULL ELSE timestamp '0001-01-01' END,NULL,NULL)::history
      FROM generate_series(1, {LIMIT + 1}) j ORDER BY j) WHERE resource = 'node-98';
"""


def seed_count(k):
    return min(k, (k + 7) // 8)


def parent_sql(where, count, skip=0, floor=False):
    # The floor is inclusive. Preserving tie parents then sorting by parent ID
    # and ordinal avoids dropping part of a page at a real or NULL timestamp.
    bound = (f"AND {PEAK} >= COALESCE((SELECT stamp FROM cutoff), ARRAY['-infinity'::timestamp])"
             if floor else '')
    return f"""SELECT id, history FROM alerts WHERE ({where}) AND {PEAK} IS NOT NULL {bound}
               ORDER BY {PEAK} DESC, id LIMIT {count} OFFSET {skip}"""


def expand(parents):
    # Keep all fields of one event while dropping repeated parent metadata.
    # Ordinality handles non-default array lower bounds and multidimensional input.
    return f"""SELECT p.id AS parent_id, h.ordinality AS pos, {ENTRY} AS item
               FROM {parents} p CROSS JOIN LATERAL unnest(p.history[1:{LIMIT}]) WITH ORDINALITY h"""


def candidate(where, size, page, adaptive, coordinates=False):
    k, offset = size * page, size * (page - 1)
    if adaptive:
        n = seed_count(k)
        parents = f"""seed AS MATERIALIZED ({parent_sql(where, n)}),
            seed_hits AS MATERIALIZED ({expand('seed')}),
            cutoff AS (SELECT ARRAY[(item).update_time] AS stamp FROM seed_hits
                       ORDER BY {RANK} OFFSET {k - 1} LIMIT 1),
            tail AS MATERIALIZED ({parent_sql(where, k - n, n, floor=True)})"""
        hits = "SELECT * FROM seed_hits UNION ALL " + expand('tail')
    else:
        parents = f"parents AS MATERIALIZED ({parent_sql(where, k)})"
        hits = expand('parents')
    identity = 'r.parent_id AS lab_parent, r.pos AS lab_pos, ' if coordinates else ''
    return f"""WITH {parents},
        winners AS MATERIALIZED (
            SELECT * FROM ({hits}) all_hits ORDER BY {RANK} LIMIT {size} OFFSET {offset}
        )
        SELECT {identity}{META}, {ITEM_FIELDS}
          FROM winners r JOIN alerts a ON a.id = r.parent_id
         ORDER BY (r.item).update_time DESC NULLS FIRST, r.parent_id, r.pos"""


def queries(where, size, page, coordinates=False):
    # Compare the actual parent/ordinal too, even if every public field matches.
    fields = ('a.id AS lab_parent, h.ordinality AS lab_pos, ' if coordinates else '') + META
    flat = prior.ORDERED.replace(META, fields).format(where=where)
    indexed = prior.CANDIDATES.replace(META, fields).format(where=where, needed='{needed}')
    return {
        'flat': prior.paged(flat, size, page),
        'pr13': prior.paged(indexed, size, page),
        'indexed_k': candidate(where, size, page, False, coordinates),
        'adaptive': candidate(where, size, page, True, coordinates),
    }


def read(sql, db, statement):
    return [json.loads(line) for line in sql(db, f'SELECT to_jsonb(t) FROM ({statement}) t').splitlines()]


def check(sql, predicates, pages, edge=False):
    checks = {}
    for scope, where in predicates.items():
        for size, page in pages:
            statements = queries(where, size, page, coordinates=True)
            expected = read(sql, 'edge' if edge else 'flat', statements['flat'])
            for form in ('indexed_k', 'adaptive') if edge else ('pr13', 'indexed_k', 'adaptive'):
                actual = read(sql, 'edge' if edge else FORMS[form], statements[form])
                prior.compare_exact(f'{scope}/{size}x{page}/{form}', expected, actual)
            checks[f'{scope}/{size}x{page}'] = len(expected)
    return checks


def plan_details(plan):
    facts = prior.plan_facts(plan)
    ctes = {}
    scans = []
    def walk(node):
        name = node.get('Subplan Name', '')
        if name.startswith('CTE '):
            ctes[name[4:]] = node['Actual Rows'] * node['Actual Loops']
        if node.get('Function Name') == 'unnest':
            scans.append({'loops': node['Actual Loops'], 'average_rows': node['Actual Rows']})
        for child in node.get('Plans', ()):
            walk(child)
    walk(plan['Plan'])
    return dict(facts, cte_rows=ctes, unnest=scans, indexes=prior.index_names(plan))


def writes(sql, rows):
    wal, hot = {}, {}
    for group, changes in prior.changes(rows).items():
        wal[group] = {db: [] for db in DATABASES}
        before = {db: list(map(int, sql(db, prior.HOT).split('|'))) for db in DATABASES}
        for index, statement in enumerate(changes):
            shift = index % len(DATABASES)
            for db in DATABASES[shift:] + DATABASES[:shift]:
                result = sql(db, f"""
                    SELECT pg_current_wal_insert_lsn() AS before \\gset
                    WITH changed AS ({statement} RETURNING 1) SELECT count(*) FROM changed;
                    SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), :'before');
                    SELECT pg_stat_force_next_flush()""").splitlines()
                if result[0] != '1':
                    raise RuntimeError(f'{db}/{group}: expected exactly one mutation')
                wal[group][db].append(int(result[1]))
        hot[group] = {}
        for db in DATABASES:
            after = map(int, sql(db, prior.HOT).split('|'))
            updates, hot_updates = [a - b for a, b in zip(after, before[db])]
            hot[group][db] = {'updates': updates, 'hot_updates': hot_updates}
    return prior.wal_summary(wal), hot


def trial(cmd, sql, args, captured):
    # Build a small independent edge DB so extreme timestamps are correctness
    # fixtures, and the timed distribution is exactly the one from PR #13.
    cmd('createdb', 'edge')
    cmd('psql', '-Xq', '-v', 'ON_ERROR_STOP=1', '-d', 'edge', '-f', prior.ROOT / 'alerta/sql/schema.sql')
    sql('edge', prior.fixture_sql(1000))
    sql('edge', EDGES)
    sql('edge', PEAK_SCHEMA)
    sql('edge', 'VACUUM ANALYZE alerts')
    predicates = captured['predicates']
    edges = dict(predicates, wide_tie="resource = 'wide-tie'", equal_bound="resource = 'equal-bound'",
                 empty="resource IN ('node-94', 'node-95')", bounds="resource IN ('node-93','node-96','node-97','node-98')",
                 multi="customer = ANY(ARRAY['rare','acme'])", absent="resource = 'missing'")
    edge_checks = check(sql, edges, ((1, 1), (10, 3), (100, 1), (1000, 2), (100, 32)), edge=True)
    for db in DATABASES:
        cmd('createdb', '-T', 'seed', db)
    sql('pr13', prior.LATEST_INDEXES)
    sql('peaks', PEAK_SCHEMA)
    for db in DATABASES:
        sql(db, 'VACUUM ANALYZE alerts')
    sql('flat', 'CHECKPOINT')
    predicates = dict(predicates, multi="customer = ANY(ARRAY['rare','acme'])")
    before = check(sql, predicates, PAGES)
    wal, hot = writes(sql, args.rows)
    after = check(sql, predicates, PAGES)
    for db in DATABASES:
        sql(db, 'VACUUM ANALYZE alerts')
    sizes = {db: json.loads(sql(db, """SELECT jsonb_object_agg(indexrelid::regclass::text,
                pg_relation_size(indexrelid)) FROM pg_index WHERE indrelid = 'alerts'::regclass""")) for db in DATABASES}
    samples, plans = {}, {}
    names = list(FORMS)
    for scope, where in predicates.items():
        for size, page in PAGES:
            label = f'{scope}/{size}x{page}'
            statements = queries(where, size, page)
            samples[label] = {name: [] for name in names}
            plans[label] = {}
            for run in range(args.samples):
                shift = run % len(names)
                for name in names[shift:] + names[:shift]:
                    plan = json.loads(sql(FORMS[name], prior.EXPLAIN + statements[name]))[0]
                    samples[label][name].append(plan_details(plan))
                    if run == 0:
                        plans[label][name] = plan
    return {
        'schema': 1, 'source': subprocess.check_output(['git', '-C', str(prior.ROOT), 'rev-parse', 'HEAD'], text=True).strip(),
        'postgres': cmd('postgres', '--version'), 'rows': args.rows, 'samples_per_case': args.samples,
        'seed_rule': 'ceil((offset + page size)/8), at least one', 'edge_checks': edge_checks,
        'checked_before_changes': before, 'checked_after_changes': after, 'wal_bytes_per_commit': wal,
        'updates': hot, 'index_bytes': sizes, 'median_execution_ms': {
            case: {form: median(sample['execution_ms'] for sample in values) for form, values in forms.items()}
            for case, forms in samples.items()}, 'samples': samples, 'first_plans': plans,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    parser.add_argument('--rows', type=int, choices=prior.SIZES, default=1000)
    parser.add_argument('--samples', type=int, choices=(1, 4, 8), default=4)
    args = parser.parse_args()
    args.source, args.source_commit = prior.ROOT, None
    with tempfile.TemporaryDirectory(prefix='fp-hist-adaptive-') as directory:
        print(json.dumps(prior.lab(Path(directory), args, experiment=trial), indent=2))


if __name__ == '__main__':
    main()
