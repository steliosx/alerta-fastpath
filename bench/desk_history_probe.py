"""Compare desk history and ranking query shapes in a disposable PostgreSQL database."""

import argparse
from contextlib import ExitStack, closing
import json
import math
from pathlib import Path
from statistics import median
import tempfile
from time import perf_counter_ns

import psycopg2

from pool_matrix import db_url, matrix

# The seed includes null and empty collections, multiple services, ties, late events,
# and pre-existing records longer than the default 100-entry presentation cap.
SEED = """
WITH fixture AS (
    SELECT a.id, split_part(a.resource,'-',2)::int AS i FROM alerts a
), parents AS (
    SELECT id,i,CASE WHEN i%41=0 THEN 121 WHEN i%17=0 THEN 0 ELSE 5+(i%33) END AS depth,
           'kind-' || lpad((i%21)::text,2,'0') AS kind FROM fixture
)
UPDATE alerts a SET customer=CASE WHEN i%7=0 THEN NULL WHEN i%3=0 THEN 'blue' ELSE 'red' END,
    event=kind, environment=CASE WHEN i%3=0 THEN 'Development' ELSE 'Production' END,
    service=CASE WHEN i%11=0 THEN '{}'::text[] WHEN i%5=0 THEN ARRAY['db','api','db'] ELSE ARRAY['api'] END,
    duplicate_count=CASE WHEN i%31=0 THEN NULL ELSE i%19 END,
    last_receive_time=a.create_time + ((i%87)*interval '1 minute'),
    history=CASE WHEN i%37=0 THEN NULL ELSE ARRAY(
        SELECT ROW('occ-'||i||'-'||(j/2), CASE WHEN j%11=0 THEN 'previous-event' ELSE kind END,
                   CASE WHEN j%3=0 THEN 'major' ELSE 'normal' END,'open',j::text,'synthetic change',
                   CASE WHEN j%3=0 THEN 'status' ELSE 'severity' END,
                   timestamp '2025-01-01' + (i/5 - j - CASE WHEN j%7=0 THEN 140 ELSE 0 END)*interval '1 second',
                   'fixture',3600)::history FROM generate_series(1,depth) j ORDER BY j
    ) END FROM parents WHERE a.id=parents.id;
"""
# A simple transactional projection, intentionally expensive on writes: replace the
# bounded row's occurrences and its summary in the same transaction. Parent metadata
# is current at read time. No public service or application schema migration uses it.
PROJECTION = """
CREATE TABLE lab_desk_history(parent text NOT NULL REFERENCES alerts(id) ON DELETE CASCADE,
    pos int NOT NULL, tenant text, occurred timestamp, item history, PRIMARY KEY(parent,pos));
CREATE INDEX lab_global_recent ON lab_desk_history(occurred DESC,parent,pos);
CREATE INDEX lab_tenant_recent ON lab_desk_history(tenant,occurred DESC,parent,pos);
CREATE TABLE lab_parent_severity(parent text PRIMARY KEY REFERENCES alerts(id) ON DELETE CASCADE,
    n bigint NOT NULL);
CREATE FUNCTION lab_reindex() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND NEW.history IS NOT DISTINCT FROM OLD.history AND
            NEW.customer IS NOT DISTINCT FROM OLD.customer THEN RETURN NEW; END IF;
    DELETE FROM lab_desk_history WHERE parent=NEW.id;
    INSERT INTO lab_desk_history
        SELECT NEW.id, pos, NEW.customer,(NEW.history[pos]).update_time, NEW.history[pos]
          FROM generate_subscripts(NEW.history,1) pos WHERE pos BETWEEN 1 AND 100;
    INSERT INTO lab_parent_severity SELECT NEW.id,count(*) FROM unnest(NEW.history) h WHERE h.type='severity'
        ON CONFLICT(parent) DO UPDATE SET n=excluded.n WHERE lab_parent_severity.n IS DISTINCT FROM excluded.n;
    RETURN NEW;
END $$;
INSERT INTO lab_desk_history
    SELECT a.id,pos,a.customer,(a.history[pos]).update_time,a.history[pos]
      FROM alerts a, LATERAL generate_subscripts(a.history,1) pos WHERE pos BETWEEN 1 AND 100;
INSERT INTO lab_parent_severity SELECT a.id,
    (SELECT count(*) FROM unnest(a.history) h WHERE h.type='severity') FROM alerts a;
CREATE TRIGGER lab_projection AFTER INSERT OR UPDATE OF history,customer ON alerts
    FOR EACH ROW EXECUTE FUNCTION lab_reindex();
"""

SUMMARY_ONLY = """
CREATE TABLE lab_parent_severity(parent text PRIMARY KEY REFERENCES alerts(id) ON DELETE CASCADE,
    n bigint NOT NULL);
CREATE FUNCTION lab_recount() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO lab_parent_severity SELECT NEW.id,count(*) FROM unnest(NEW.history) h WHERE h.type='severity'
        ON CONFLICT(parent) DO UPDATE SET n=excluded.n WHERE lab_parent_severity.n IS DISTINCT FROM excluded.n;
    RETURN NEW;
END $$;
INSERT INTO lab_parent_severity SELECT a.id,
    (SELECT count(*) FROM unnest(a.history) h WHERE h.type='severity') FROM alerts a;
CREATE TRIGGER lab_summary AFTER INSERT OR UPDATE OF history ON alerts
    FOR EACH ROW EXECUTE FUNCTION lab_recount();
"""


def history_query(projected, tenant, limit, node=None):
    if projected:
        source = 'lab_desk_history e JOIN alerts a ON a.id=e.parent'
        fields = '(e.item).*'
        sort = 'e.occurred DESC,e.parent,e.pos'
        owner = 'e.tenant'
    else:
        source = 'alerts a CROSS JOIN LATERAL unnest(a.history[1:100]) WITH ORDINALITY h'
        fields = 'h.id,h.event,h.severity,h.status,h.value,h.text,h.type,h.update_time,h."user",h.timeout'
        sort = 'h.update_time DESC,a.id,h.ordinality'
        owner = 'a.customer'
    # Both SQL forms return the fields consumed by the history view. The inherited
    # unnest implementation additionally selects the whole history array then drops it.
    test = f"{owner}='blue'" if tenant else 'TRUE'
    if node is not None:
        test += f" AND a.resource='node-{int(node)}'"
    return f'''SELECT a.resource,a.environment,a.service,a."group",a.tags,a.attributes,a.origin,a.customer,{fields}
        FROM {source} WHERE {test} ORDER BY {sort} LIMIT {limit}'''


def ranking_query(projected, standing, group_only):
    if projected:
        source = 'alerts a JOIN lab_parent_severity s ON s.parent=a.id CROSS JOIN LATERAL unnest(a.service) v'
        n, test = 's.n', 's.n>0'
    else:
        source = 'alerts a CROSS JOIN LATERAL unnest(a.service) v CROSS JOIN LATERAL unnest(a.history) h'
        n, test = '1', "h.type='severity'"
    aggregation = f'sum((a.last_receive_time-a.create_time)*{n})' if standing else 'NULL::interval'
    where = f"{test} AND a.customer='blue'"
    if group_only:
        where += " AND a.event='kind-03'"
    rank = 'life' if standing else 'n'
    return f'''SELECT a.event,sum({n}) AS n,sum(a.duplicate_count*{n}),{aggregation} AS life,
        array_agg(DISTINCT a.environment ORDER BY a.environment),array_agg(DISTINCT v ORDER BY v),
        array_agg(DISTINCT ARRAY[a.id,a.resource] ORDER BY ARRAY[a.id,a.resource])
        FROM {source} WHERE {where} GROUP BY a.event ORDER BY {rank} DESC,a.event LIMIT 10'''


def summaries(values):
    return dict(samples=len(values), p50_ms=round(median(values), 3),
                p95_ms=round(sorted(values)[math.ceil(len(values) * .95) - 1], 3))


def run(lab, env, args, cmd, sql, source):
    sql('seed', SEED)
    sql('seed', 'VACUUM ANALYZE alerts')
    names = ('history_source', 'history_projection', 'history_summary')
    with ExitStack() as stack:
        cursors = []
        for name in names:
            cmd('createdb', '-T', 'seed', name)
            conn = psycopg2.connect(db_url(name, lab), user=env['PGUSER'], password=env['PGPASSWORD'])
            stack.enter_context(closing(conn))
            conn.autocommit = True
            cur = stack.enter_context(conn.cursor())
            cur.execute("SET statement_timeout='20s'")
            cur.execute("SET max_parallel_workers_per_gather=0")
            cursors.append(cur)
        for arm, schema in ((1, PROJECTION), (2, SUMMARY_ONLY)):
            cursors[arm].execute(schema)
            cursors[arm].execute('ANALYZE')

        def fetch(arm, query, params=None):
            cursor = cursors[arm]
            cursor.execute(query, params)
            return cursor.fetchall()

        names_and_queries = []
        for scope in ('all', 'blue', 'single'):
            for limit in (10, 100):
                pair = [history_query(arm, scope != 'all', limit, 3 if scope == 'single' else None) for arm in (False, True)]
                names_and_queries.append((f'history_{scope}_{limit}', pair))
        for standing in (False, True):
            for group in (False, True):
                pair = [ranking_query(arm, standing, group) for arm in (False, True)]
                names_and_queries.append((('standing' if standing else 'flapping') + ('_detail' if group else '_ranking'), pair))

        def compare(n):
            result = {}
            for case, pair in names_and_queries:
                readings = [[], []]
                for rep in range(n + 1):
                    values = [None, None]
                    for arm in ((0, 1) if rep % 2 == 0 else (1, 0)):
                        start = perf_counter_ns()
                        values[arm] = fetch(arm, pair[arm])
                        elapsed = (perf_counter_ns() - start) / 1e6
                        if rep:
                            readings[arm].append(elapsed)
                    if not values[0] or values[0] != values[1]:
                        raise ValueError(f'Different or empty desk rows: {case}')
                result[case] = dict(rows=len(values[0]), array=summaries(readings[0]), projected=summaries(readings[1]))
            return result

        before = compare(args.repetitions)
        sizes = fetch(1, """
            SELECT pg_total_relation_size('alerts'), pg_total_relation_size('lab_desk_history'),
                   pg_total_relation_size('lab_parent_severity'), (SELECT count(*) FROM lab_desk_history)
        """)[0]
        distribution = fetch(0, """
            SELECT count(*) FILTER (WHERE cardinality(history)>100), count(*) FILTER (WHERE history IS NULL),
                   count(*) FILTER (WHERE cardinality(history)=0) FROM alerts
        """)[0]
        # Include a delayed timestamp at the front of the array and an arrival newer
        # than every old event, then change tenant, metadata and memberships. Alternating
        # which database runs first limits warm-host bias. Each UPDATE commits once.
        write_samples = [[], [], []]
        write_wal = [[], [], []]
        update = """UPDATE alerts SET history=(ARRAY[ROW(%s,'new-event','major','ack','1','late-or-new',
            'severity',%s::timestamp,'fixture',3600)::history] || history)[1:100], duplicate_count=coalesce(duplicate_count,0)+1
            WHERE resource=%s RETURNING id"""
        for i in range(60):
            node = 3 if i % 2 == 0 else 100 + i
            stamp = '2024-01-01' if i % 3 == 0 else '2026-01-01'
            for arm in ((0, 1, 2), (2, 0, 1), (1, 2, 0))[i % 3]:
                lsn = fetch(arm, "SELECT pg_current_wal_insert_lsn()")[0][0]
                start = perf_counter_ns()
                updated = fetch(arm, update, (f'desk-write-{i}', stamp, f'node-{node}'))
                write_samples[arm].append((perf_counter_ns() - start) / 1e6)
                wal = fetch(arm, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), %s::pg_lsn)", (lsn,))[0][0]
                write_wal[arm].append(int(wal))
                if len(updated) != 1:
                    raise RuntimeError('Missing write target')
        for arm in (0, 1, 2):
            cursors[arm].execute("""
                UPDATE alerts SET customer='red' WHERE resource='node-6';
                UPDATE alerts SET customer='blue', event='kind-03', service=ARRAY['db','db'] WHERE resource='node-8';
                DELETE FROM alerts WHERE resource='node-9'
            """)
        after = compare(1)
        for node, should_be_visible in ((6, False), (8, True), (9, False), (3, True)):
            control = fetch(0, history_query(False, True, 100, node))
            observed = fetch(1, history_query(True, True, 100, node))
            if control != observed or bool(observed) != should_be_visible:
                raise RuntimeError('Incorrect tenant or deletion membership')
            if node == 3:
                positions = [row[8] for row in observed]
                if positions.index('desk-write-0') <= positions.index('desk-write-2'):
                    raise RuntimeError('A late event was sorted by arrival instead of event time')
        for name, pair in names_and_queries:
            if name.startswith(('standing', 'flapping')) and fetch(0, pair[0]) != fetch(2, pair[1]):
                raise RuntimeError('Summary-only ranking differs after mutation')
        write_results = {}
        for arm, name in enumerate(('array', 'projected', 'summary_only')):
            wal = write_wal[arm]
            write_results[name] = dict(**summaries(write_samples[arm]), wal_bytes_p50=int(median(wal)),
                                       wal_bytes_total=sum(wal))
        return dict(
            source=source, postgres=cmd('postgres', '--version'), fixture_alerts=args.rows,
            retained_entries=sizes[3], long_arrays=distribution[0], null_arrays=distribution[1],
            empty_arrays=distribution[2], storage_bytes=dict(alerts_including_indexes_and_toast=sizes[0],
                history_projection=sizes[1], severity_summary=sizes[2]),
            reads=before, writes=write_results, equivalent_after_mutation=list(after),
            method='Warm SQL + result decoding, alternating arms, fixed tenant or all-authorized. No HTTP/auth time.',
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    parser.add_argument('--rows', type=int, choices=(1000, 10000), default=1000)
    parser.add_argument('--repetitions', type=int, choices=range(3, 22), default=9)
    args = parser.parse_args()

    def experiment(lab, env, key, cmd, sql, baseline, source):
        return run(lab, env, args, cmd, sql, source)

    with tempfile.TemporaryDirectory(prefix='fp-history-') as directory:
        print(json.dumps(matrix(Path(directory), args, experiment=experiment), indent=2))


if __name__ == '__main__':
    main()
