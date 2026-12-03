"""Compare Python values produced by each actual wheel for server-encoded synthetic histories."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from uuid import UUID

import psycopg2
from psycopg2.extras import register_composite


def run(uri, candidate):
    factory = {}
    if candidate:
        from alerta.database.backends.postgres.history_cast import HistoryCaster
        factory['factory'] = HistoryCaster
    fields = (None, '', 'NULL', 'plain text', '(bracket)', 'contains,comma', '© è 🐈', 'a"b',
              'dev\\path', '","', '\n\r\t', 'odd ) , "("', str(UUID(int=7)))
    digest = sha256()
    with psycopg2.connect(uri) as conn, conn.cursor() as c:
        register_composite('public.history', c, **factory)
        c.execute("""
            WITH r AS (SELECT (row_number() OVER())::int n,x,y FROM unnest(%s::text[]) x
                       CROSS JOIN unnest(%s::text[]) y),
              vals AS (SELECT n,ROW(x,'Capacity','major','ack',y,x,'severity',
                         CASE WHEN n%%3=0 THEN NULL ELSE timestamp '2026-12-03 05:08:09.123456' END,
                         x,n)::history h FROM r)
            SELECT n,h,ARRAY[h,NULL,h],array_fill(h,ARRAY[2,2],ARRAY[0,-1]),h::text
            FROM vals ORDER BY n
            """, (list(fields),list(fields)))
        rows=c.fetchall()
    if len(rows)!=len(fields)**2:
        raise ValueError('Missing server-generated history records')
    def normalize(value):
        if isinstance(value,list):
            return ['array',[normalize(i) for i in value]]
        if isinstance(value,tuple):
            return [type(value).__name__,list(value._fields),[normalize(i) for i in value]]
        return [type(value).__name__,str(value)]
    for n,hist,linear,multidim,encoded in rows:
        if linear!=[hist,None,hist] or multidim!=[[hist,hist],[hist,hist]] or hist.timeout!=n:
            raise ValueError('NULL, nested arrays, or integer leaf cast disagreed')
        digest.update(json.dumps([n,normalize(hist),normalize(linear),normalize(multidim),encoded],
                                 ensure_ascii=True).encode())
    return {'cases':len(rows),'casts_sha256':digest.hexdigest()}


if __name__=='__main__':
    print(json.dumps(run(os.environ['DATABASE_URL'],sys.argv[1]=='candidate')))
