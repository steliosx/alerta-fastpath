"""Benchmark-only WSGI adapter. All auth, aggregate, response and alternate query paths remain shipped."""
import json
import os
from pathlib import Path
from time import perf_counter_ns

from flask import g, request
from alerta import __file__ as installed
from alerta.app import alarm_model
from alerta.database.backends.postgres.base import Backend
from alerta.fastpath import create_app


def candidates(form,where,scoped):
    rank_source='unnest(%(lab_labels)s::text[],%(lab_ranks)s::bigint[]) AS ranks(label,priority)'
    if form=='narrow':
        return f"""SELECT id AS chosen_id,last_receive_time AS stamp,ranks.priority
                     FROM alerts JOIN {rank_source} ON severity=ranks.label WHERE {where}"""
    domains='CROSS JOIN (SELECT DISTINCT customer_name FROM unnest(%(customers)s::text[]) AS t(customer_name)) AS scope' if scoped else ''
    equality='AND alerts.customer=scope.customer_name' if scoped else ''
    return f"""SELECT hit.chosen_id,hit.stamp,ranks.priority FROM {rank_source} {domains}
               CROSS JOIN LATERAL (
                  SELECT id AS chosen_id,last_receive_time AS stamp FROM alerts
                   WHERE ({where}) AND severity=ranks.label {equality}
                   ORDER BY last_receive_time DESC,id ASC LIMIT %(lab_cap)s
               ) hit"""


def statement(form,where,select,scoped):
    order='priority,stamp DESC,chosen_id'
    # K+1 covers the preceding/next boundary and every pair *within* the page,
    # including aliases with equal configured priority. ID is an internal
    # deterministic work key, never a replacement for legacy tie selection.
    return f"""WITH cap AS MATERIALIZED (
          SELECT * FROM ({candidates(form,where,scoped)}) found ORDER BY {order} LIMIT %(lab_cap)s
        ), marked AS (
          SELECT *,((lag(priority) OVER w=priority AND lag(stamp) OVER w=stamp)
                 OR (lead(priority) OVER w=priority AND lead(stamp) OVER w=stamp)) AS tied
            FROM cap WINDOW w AS (ORDER BY {order})
        ), picked AS MATERIALIZED (
          SELECT * FROM marked ORDER BY {order} LIMIT %(lab_limit)s OFFSET %(lab_offset)s
        )
        SELECT {'alerts.*' if select=='*' else select},coalesce(tied,false) AS lab_tie
          FROM alerts JOIN picked ON alerts.id=picked.chosen_id WHERE {where} ORDER BY {order}"""


def application():
    if not Path(installed).resolve().is_relative_to(Path(os.environ['QUALIFIED_VENV'])):
        raise RuntimeError('Expected installed Fastpath wheel')
    app=create_app()
    original=Backend._select_alert_page
    fetch=Backend._fetchall
    def measured_fetch(self,sql,bind,limit=None,offset=0):
        if getattr(g,'lab_page',False) and request.headers.get('X-Lab-Plan')=='yes':
            # Inspect the same full-projection statement, with identical limit,
            # offset and variables. Do not include these separate reads in timing.
            limited=sql+(f' LIMIT {limit} OFFSET {offset}' if limit is not None else '')
            with self.get_db().cursor() as cur:
                cur.execute('EXPLAIN (ANALYZE,BUFFERS,TIMING OFF,FORMAT JSON) '+limited,bind)
                plan=cur.fetchone()[0][0]
                plan=plan if isinstance(plan,dict) else json.loads(plan)
                nodes=[]
                def walk(node):
                    nodes.append([node['Node Type'],node.get('Index Name'),node['Actual Rows'],node['Actual Loops'],
                                  node.get('Sort Method'),node.get('Plan Width'),node.get('Rows Removed by Filter',0)])
                    for child in node.get('Plans',[]): walk(child)
                walk(plan['Plan'])
                g.lab_plans.append(dict(execution_ms=plan['Execution Time'],hits=plan['Plan']['Shared Hit Blocks'],
                                        reads=plan['Plan']['Shared Read Blocks'],temp_blocks=plan['Plan'].get('Temp Written Blocks',0),nodes=nodes))
        return fetch(self,sql,bind,limit=limit,offset=offset)
    Backend._fetchall=measured_fetch

    def choose(self,q,select,page,size):
        mode=request.headers.get('X-Lab-Form','stock')
        if mode not in ('stock','narrow','lateral'): raise ValueError('Unknown lab form')
        cutoff='to_date' in q.vars
        customers=g.customers
        predicates=['1=1']
        expected={}
        if customers:
            predicates.append('AND customer=ANY(%(customers)s)')
            expected['customers']=customers
        if cutoff:
            predicates.append('AND last_receive_time <= %(to_date)s')
            expected['to_date']=q.vars['to_date']
        if 'status' in q.vars:
            predicates.append('AND "status"=%(status)s')
            expected['status']=q.vars['status']
        ranks=alarm_model.Severity
        eligible=(request.path=='/alerts' and request.method=='GET' and q.sort=='s.code ASC,last_receive_time DESC'
            and q.where=='\n'.join(predicates) and q.vars==expected and cutoff and size in (10,50)
            and page in (1,2) and ranks and all(isinstance(k,str) and type(v) is int and -(2**63)<=v<2**63 for k,v in ranks.items())
            and (not customers or isinstance(customers,list) and all(type(s) is str for s in customers)))
        g.lab_form='stock'
        g.lab_page=True
        g.lab_plans=[]
        start=perf_counter_ns()
        try:
            if mode=='stock' or not eligible:
                return original(self,q,select,page,size)
            args=dict(q.vars,lab_labels=list(ranks),lab_ranks=list(ranks.values()),lab_cap=page*size+1,
                      lab_limit=size,lab_offset=(page-1)*size)
            rows=self._fetchall(statement(mode,q.where,select,bool(customers)),args)
            if any(row.lab_tie for row in rows):
                g.lab_form=mode+'-tie-fallback'
                return original(self,q,select,page,size)
            g.lab_form=mode
            return rows
        finally:
            g.lab_us=(perf_counter_ns()-start)//1000
            g.lab_page=False
    Backend._select_alert_page=choose
    @app.after_request
    def annotate(reply):
        if hasattr(g,'lab_form'):
            reply.headers['X-Lab-Form']=g.lab_form
            reply.headers['X-Lab-Page-Us']=str(g.lab_us)
            if g.lab_plans:
                reply.headers['X-Lab-Plans']=json.dumps(g.lab_plans,separators=(',',':'))
        return reply
    return app
