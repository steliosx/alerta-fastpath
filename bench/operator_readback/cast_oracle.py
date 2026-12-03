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
            WITH r AS (SELECT (ix*100+iy)::int *2+width n,x,y,width FROM unnest(%s::text[]) WITH ORDINALITY a(x,ix)
                       CROSS JOIN unnest(%s::text[]) WITH ORDINALITY b(y,iy) CROSS JOIN (VALUES (0),(1)) sizes(width)),
              vals AS (SELECT n,ROW(x,CASE WHEN width=1 THEN repeat('wide Ω ',128) ELSE 'Capacity' END,'major','ack',y,x,'severity',
                         CASE WHEN n%%3=0 THEN NULL ELSE timestamp '2026-12-03 05:08:09.123456' END,
                         x,n)::history h FROM r)
            SELECT n,h,ARRAY[h,NULL,h],array_fill(h,ARRAY[2,2]),h::text
            FROM vals ORDER BY n
            """, (list(fields),list(fields)))
        rows=c.fetchall()
        c.execute('SELECT array_fill(ROW(NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,2)::history,'
                  'ARRAY[2,2],ARRAY[0,-1])')
        try:
            shifted=c.fetchone()[0]
        except (psycopg2.Error,ValueError) as exc:
            shifted_result=type(exc).__name__
        else:
            if len(shifted)!=2 or len(shifted[0])!=2 or shifted[0][0].timeout!=2:
                raise ValueError('Shifted bounds produced wrong nested result')
            shifted_result='parsed'
    if len(rows)!=2*len(fields)**2:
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
    return {'cases':len(rows),'casts_sha256':digest.hexdigest(),'shifted_array':shifted_result}


if __name__=='__main__':
    print(json.dumps(run(os.environ['DATABASE_URL'],sys.argv[1]=='candidate')))
