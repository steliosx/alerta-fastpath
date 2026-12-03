"""Fixture-only adapter for the installed, unfiltered endpoint on an isolated clone."""
import os
from pathlib import Path

from flask import g, request
from alerta import __file__ as installed
from alerta.database.backends.postgres.base import Backend
from alerta.fastpath import create_app


def application():
    if not Path(installed).resolve().is_relative_to(Path(os.environ['QUALIFIED_VENV'])):
        raise RuntimeError('Expected an installed wheel')
    app=create_app()
    original=Backend.get_severity_status_counts
    if os.environ['LAB_BUCKETS']!='0':
        def counts(self, query=None):
            customers=g.customers
            bindings={'customers':customers} if customers else {}
            where='1=1\nAND customer=ANY(%(customers)s)' if customers else '1=1'
            if (request.path!='/alerts/count' or request.method!='GET' or request.args or
                    query is None or query.where!=where or query.vars!=bindings):
                return original(self,query)
            g.used_buckets=True
            clause='AND (key).customer=ANY(%(customers)s)' if customers else ''
            statement=f"""SELECT (key).severity AS severity,(key).status AS status,
                GROUPING((key).status) AS by_severity,SUM(n)::bigint AS n
                FROM lab_count.totals WHERE n>0 {clause} GROUP BY GROUPING SETS (((key).severity),((key).status))"""
            sev,status={},{}
            for row in self._fetchall(statement,bindings):
                (sev if row.by_severity else status)[row.severity if row.by_severity else row.status]=row.n
            return sev,status
        Backend.get_severity_status_counts=counts
    @app.after_request
    def record(response):
        response.headers['X-Lab-Count']='bucket' if getattr(g,'used_buckets',False) else 'original'
        return response
    return app
