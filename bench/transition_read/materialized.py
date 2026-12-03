"""A falsifiable comparison of arbitrary timestamp ties on two physically different heaps."""
from collections import Counter, defaultdict
from contextlib import closing
from hashlib import sha256
import json
import random
from types import SimpleNamespace
from unittest.mock import patch

from flask import Flask
from psycopg2 import sql
from psycopg2.extras import execute_values

from alerta.database.backends.postgres import Backend

from wire import proxy

SEEDS = 64
LAYOUTS = ('heap_forward', 'heap_reverse')
SETTINGS = {
    'stock_4mb': ('4MB', True, True),
    'scan_64kb': ('64kB', False, False),
    'index_4mb': ('4MB', True, False),
}


def actual_query():
    backend = Backend()
    app = Flask(__name__)
    app.config['HISTORY_LIMIT'] = 100
    with app.app_context(), patch.object(backend, '_select_rows', return_value=[]) as query:
        backend.get_recent_alert_history(SimpleNamespace(
            resource='placeholder', event='target', environment='Lab', customer='east'))
    text, _ = query.call_args.args
    if not text.endswith(' LIMIT 100 OFFSET 0') or query.call_args.kwargs != {'fetch_size': 2}:
        raise ValueError('Control history lookup changed')
    return text


def fixture_parents(seed):
    rng = random.Random(89461281 + seed)
    # Multiple parents, some contributing only through their correlate membership.
    n = (1, 2, 3, 5, 8, 12)[seed % 6]
    for parent in range(n):
        for tenant in ('west', 'east'):
            aid = f'{tenant}-{seed:02d}-{parent:02d}'
            depth = rng.choice((1, 2, 3, 40, 99, 100, 120, 131))
            if seed % 8 == 0:
                depth = 0 if parent % 2 == 0 else None
            if seed % 8 in (1, 2):
                depth = 125
            history = []
            for j in range(depth or 0):
                mode = seed % 8
                rank = rng.choice((1, 1, 2, 4, 5))
                if mode == 1:
                    rank = 1
                elif mode == 2:
                    rank = None if j % 3 == 0 else rank
                elif mode == 3:
                    rank = parent*1000+j
                elif mode == 4:
                    rank = rng.randrange(16)
                value = f'{parent}/{j}/{rng.randrange(12000)}'
                history.append(dict(id=f'{aid}/{j}', event=('other' if parent else 'target'),
                                    severity='major', status=rng.choice(('open','shelved','ack')),
                                    value=value, text=('wide '*80 if parent%2 else 'short'),
                                    type='status', update_time=None if rank is None else f'2024-01-01 {rank//3600:02d}:{rank//60%60:02d}:{rank%60:02d}',
                                    user='fixture', timeout=parent*1000+j))
            yield (aid, f'fuzz-{seed}', 'other' if parent else 'target', 'Lab', tenant,
                   ['target'] if parent else [], json.dumps({'bucket': parent}),
                   json.dumps(history) if depth is not None else None)


def create_fixtures(c):
    c.execute('CREATE SCHEMA heap_forward')
    c.execute('CREATE SCHEMA heap_reverse')
    for schema in LAYOUTS:
        c.execute(sql.SQL('CREATE TABLE {}.alerts (LIKE public.alerts INCLUDING DEFAULTS)')
                  .format(sql.Identifier(schema)))
    values = [row for seed in range(SEEDS) for row in fixture_parents(seed)]
    execute_values(c, """
        INSERT INTO heap_forward.alerts(id,resource,event,environment,customer,correlate,attributes,history)
        SELECT id,resource,event,environment,customer,correlate,attrs::jsonb,CASE WHEN entries IS NULL
            THEN NULL::public.history[] ELSE ARRAY(SELECT h FROM jsonb_populate_recordset(NULL::public.history,entries::jsonb) h) END
        FROM (VALUES %s) s(id,resource,event,environment,customer,correlate,attrs,entries)
        """, values, page_size=20)
    c.execute('INSERT INTO heap_reverse.alerts SELECT * FROM heap_forward.alerts ORDER BY ctid DESC')
    for schema in LAYOUTS:
        c.execute(sql.SQL('CREATE INDEX ON {}.alerts (environment,resource,customer,id DESC)').format(sql.Identifier(schema)))
        c.execute(sql.SQL('ANALYZE {}.alerts').format(sql.Identifier(schema)))
    c.execute("""SELECT count(*) FROM heap_forward.alerts a FULL JOIN heap_reverse.alerts b USING(id)
                 WHERE to_jsonb(a) IS DISTINCT FROM to_jsonb(b)""")
    if c.fetchone()[0]:
        raise ValueError('Comparison heaps differ in logical values')


def plan_tree(node):
    attrs = ('Node Type', 'Plan Rows', 'Actual Rows', 'Actual Loops', 'Sort Key', 'Sort Method', 'Sort Space Type',
             'Sort Space Used', 'Index Name', 'CTE Name', 'Subplan Name', 'Temp Read Blocks', 'Temp Written Blocks')
    result = {k: node[k] for k in attrs if k in node}
    if 'Plans' in node:
        result['Plans'] = [plan_tree(subplan) for subplan in node['Plans']]
    return result


def query_pair(cur, observer, statement, bindings):
    mark = observer.mark()
    cur.execute(statement, bindings)
    rows = cur.fetchmany(2)
    seen = observer.since(mark)
    if len(seen) != 1:
        raise ValueError(f'Expected one observed history statement, saw {len(seen)}')
    effect = (rows[0][11], rows[0][12]) if rows else (None, None)
    effect += (rows[1][11], rows[1][17]) if len(rows)>1 else (None,None)
    trace = seen[0]
    return tuple(trace['first_two']), effect


def run_differential(rig, port, connect):
    original = actual_query()
    forms = {'legacy': original,
             'materialized': 'WITH ranked AS MATERIALIZED (' + original + ') SELECT * FROM ranked LIMIT 2 OFFSET 0',
             'naive2': original.removesuffix(' LIMIT 100 OFFSET 0') + ' LIMIT 2 OFFSET 0'}
    with closing(connect('control',rig)) as db, db.cursor() as c:
        create_fixtures(c)
    tally = Counter()
    cases = defaultdict(Counter)
    examples = defaultdict(list)
    reference_outcomes = {}
    plans = {}
    sockdir = rig/'wire-differential'
    with proxy(rig/f'.s.PGSQL.{port}',sockdir,port) as observer, closing(connect('control',sockdir)) as db:
        db.autocommit = False
        db.set_session(isolation_level='REPEATABLE READ', readonly=True)
        with db.cursor() as c:
            c.execute('SET LOCAL jit=off')
            c.execute('SET LOCAL max_parallel_workers_per_gather=0')
            for schema in LAYOUTS:
                c.execute(sql.SQL('SET LOCAL search_path TO {},public').format(sql.Identifier(schema)))
                for mode,(memory,index,bitmap) in SETTINGS.items():
                    c.execute('SET LOCAL work_mem=%s',(memory,))
                    c.execute('SET LOCAL enable_indexscan=%s',(index,))
                    c.execute('SET LOCAL enable_bitmapscan=%s',(bitmap,))
                    c.execute('SET LOCAL enable_seqscan=%s',(mode!='index_4mb',))
                    for seed in range(SEEDS):
                        bindings=dict(resource=f'fuzz-{seed}',event='target',environment='Lab',customer='east')
                        base=query_pair(c,observer,original,bindings)
                        for arm in ('materialized','naive2','legacy_repeat'):
                            pair=query_pair(c,observer,forms.get(arm,original),bindings)
                            counts=cases[arm]
                            counts['compared']+=1
                            if pair[0]!=base[0]:
                                counts['different_row_pair']+=1
                                if pair[1]!=base[1]:
                                    counts['different_transition_inputs']+=1
                                if len(examples[arm])<4:
                                    examples[arm].append(dict(layout=schema,mode=mode,seed=seed,
                                                              reference=base,observed=pair))
                        key=(mode,seed)
                        if schema==LAYOUTS[0]:
                            reference_outcomes[key]=base
                        else:
                            tally['same_logical_rows_layout_comparisons']+=1
                            if base!=reference_outcomes[key]:
                                tally['original_changed_between_layouts']+=1
                                if len(examples['original_layout'])<2:
                                    examples['original_layout'].append(dict(mode=mode,seed=seed,
                                        forward=reference_outcomes[key],reverse=base))
                        if schema==LAYOUTS[0] and seed in (1,2,5):
                            for arm,statement in forms.items():
                                c.execute('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+statement, bindings)
                                plans[f'{mode}/seed-{seed}/{arm}']=plan_tree(c.fetchone()[0][0]['Plan'])
    if not cases['naive2']['different_transition_inputs']:
        raise ValueError('Negative control did not discriminate tied transition inputs')
    return {'seeds':SEEDS,'comparisons':cases,'layout_controls':tally,'examples':examples,'plans':plans,
            'query_sha256':{arm:sha256(s.encode()).hexdigest() for arm,s in forms.items()}}
