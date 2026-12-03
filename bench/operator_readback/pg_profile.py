"""Measure server text output, client typecasting, model work and actual private DataRow frames."""
from contextlib import closing
import json
from time import perf_counter_ns, process_time_ns

from flask import Flask
import psycopg2
from psycopg2.extras import NamedTupleCursor, register_composite

from alerta.models.alert import Alert
from pg_wire import proxy
from pool_matrix import db_url, DB_PORT

QUERIES = {
    'native': 'SELECT *',
    'raw': 'SELECT *',
    'compact': 'SELECT id,resource,status,update_time',
    'json': 'SELECT id,resource,status,update_time,to_jsonb(history)::text AS history',
}
PREDICATE = ' FROM alerts WHERE id=%(id)s AND customer=ANY(%(customers)s)'


def clocks():
    return perf_counter_ns(),process_time_ns()


def times(start,end):
    return {'wall_ms':round((end[0]-start[0])/1e6,6),'cpu_ms':round((end[1]-start[1])/1e6,6)}


def query(cursor, mode, target, depth):
    stmt = f'/* desk-pg-profile {mode} */ '+QUERIES[mode]+PREDICATE
    start = clocks()
    cursor.execute(stmt,dict(id=target,customers=['east']))
    received = clocks()
    row = cursor.fetchone()
    fetched = clocks()
    if row is None or row.id!=target or row.status!='open':
        raise ValueError('Unexpected fixture row')
    if mode=='native':
        if len(row.history)!=depth or not isinstance(row.history[0],tuple):
            raise ValueError('Missing PostgreSQL composite parser')
        model = Alert.from_db(row)
        modeled = clocks()
        detail = model.serialize
        if detail['id']!=target or len(detail['history'])!=depth:
            raise ValueError('Unexpected application model')
    elif mode=='raw':
        if not isinstance(row.history,str):
            raise ValueError('Unexpected default text decoder')
        modeled = clocks()
    elif mode=='json':
        history = json.loads(row.history)
        if len(history)!=depth or history[0]['type']!='status':
            raise ValueError('JSON history parity failed')
        modeled = clocks()
    else:
        modeled = clocks()
    rendered = clocks()
    return {'execute':times(start,received),'fetchone':times(received,fetched),
            'model_or_json_loads':times(fetched,modeled),'serialize':times(modeled,rendered)}


def cursors(conn):
    all_cursors={m:conn.cursor(cursor_factory=NamedTupleCursor) for m in QUERIES}
    register_composite('public.history',all_cursors['native'])
    return all_cursors


def profile(rig,shallow,deep):
    app=Flask('profile')
    app.config.update(ALERT_TIMEOUT=3600, BASE_URL='https://fixture.invalid/')
    data={}
    with app.test_request_context('/'), closing(psycopg2.connect(db_url('control',rig))) as conn:
        conn.autocommit=True
        each=cursors(conn)
        for target,shape,depth in [(shallow,'shallow',1),(deep,'deep',99)]:
            params=dict(id=target,customers=['east'])
            data[shape]={m:{'samples':[]} for m in QUERIES}
            for i in range(101):
                modes=list(QUERIES)
                first=i%len(modes)
                for mode in modes[first:]+modes[:first]:
                    sample=query(each[mode],mode,target,depth)
                    if i:
                        data[shape][mode]['samples'].append(sample)
            for mode,cols in QUERIES.items():
                cur=each[mode]
                cur.execute('EXPLAIN (ANALYZE,BUFFERS,SERIALIZE TEXT,FORMAT JSON) '+cols+PREDICATE,params)
                data[shape][mode]['server_plan']=cur.fetchone()[0][0]
    direct=rig/f'.s.PGSQL.{DB_PORT}'
    sockdir=rig/'pgwire'
    with proxy(direct,sockdir,DB_PORT) as observer, closing(psycopg2.connect(db_url('control',sockdir))) as conn:
        conn.autocommit=True
        each=cursors(conn)
        for target,shape in [(shallow,'shallow'),(deep,'deep')]:
            for mode,cols in QUERIES.items():
                mark=observer.mark()
                cur=each[mode]
                cur.execute(f'/* desk-pg-profile {mode} */ '+cols+PREDICATE,dict(id=target,customers=['east']))
                if cur.fetchone().id!=target:
                    raise ValueError('Wrong wire fixture identity')
                trace=observer.since(mark)
                if len(trace)!=1 or trace[0]['rows']!=1 or trace[0]['limit']!=mode:
                    raise ValueError('Unmatched protocol trace')
                data[shape][mode]['wire_bytes']=trace[0]['datarow_bytes']
                data[shape][mode]['backend_bytes']=trace[0]['backend_bytes']
    return data
