"""Choose ordering indexes for a desktop open-alert or severity filter."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import psycopg2
sys.path.insert(0,str(Path(__file__).resolve().parent))
import multi_customer_queue as joint
from operator_browser import lab_api
from pool_matrix import db_url, matrix

LAYOUTS = {
    'baseline':None,
    'global':'CREATE INDEX desk_order ON alerts(last_receive_time DESC,id DESC)',
    'tenant':'CREATE INDEX desk_order ON alerts(customer,last_receive_time DESC,id DESC)',
    'open_partial':"CREATE INDEX desk_order ON alerts(customer,last_receive_time DESC,id DESC) WHERE status='open'",
    'status':'CREATE INDEX desk_order ON alerts(customer,status,last_receive_time DESC,id DESC)',
    'severity':'CREATE INDEX desk_order ON alerts(customer,severity,last_receive_time DESC,id DESC)',
}
SCOPES={'large':['large'],'small':['small'],'shared':['large','small']}
joint.SCOPES.update(SCOPES)
FILTERS=(('open','status','open'),('old_ack','status','ack'),('rare','severity','critical'),('common','severity','normal'),('missing','status','absent'))


def plans(export):
    sys.path.insert(0,str(export))
    from alerta.app import db
    from alerta.fastpath import create_app
    from alerta.views.queue import _filtered_query
    from flask import g
    from werkzeug.datastructures import MultiDict
    result={}
    app=create_app()
    with app.test_request_context('/'), closing(psycopg2.connect(os.environ['DATABASE_URL'])) as conn,conn.cursor() as cur:
        for role,customers in SCOPES.items():
            g.customers=customers
            for name,field,value in FILTERS:
                query=_filtered_query(MultiDict(),{field:[value]},joint.CUTOFF,ordered_page=True)
                with patch.object(db,'_fetchall',return_value=[]) as captured:
                    db.get_operator_queue(query, 11)
                sql,bind=captured.call_args.args
                cur.execute('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql,bind)
                plan=cur.fetchone()[0][0]['Plan']
                result[role+'/'+name]={'hint':'_queue_single_customer' in bind,
                                       'blocks':plan['Shared Hit Blocks']+plan['Shared Read Blocks'],'plan':plan}
    print(json.dumps(result))


def trial(args,lab,env,admin,cmd,sql,base,source):
    sql('seed',f"""UPDATE alerts SET customer=CASE WHEN n%10<6 THEN 'large' WHEN n%10=6 THEN 'small' ELSE 'other' END,
            status=CASE WHEN n<={args.rows//10} THEN 'ack' WHEN n%7<2 THEN 'open' ELSE 'closed' END,
            severity=CASE WHEN n%103=0 THEN 'critical' ELSE 'normal' END,
            last_receive_time=timestamp '2020-01-01'+(n/32)*interval '1 minute'
            FROM (SELECT id AS row_id, substring(resource FROM 6)::integer AS n FROM alerts) fixture
            WHERE id=row_id; VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as cfg:
        cfg.write(f"\nCUSTOMER_VIEWS=True\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\nFASTPATH_FILTERED_CUSTOMER_QUEUE=os.environ.get('SCALAR_FILTER')=='on'\n")
    tokens={role:'Bearer '+joint.token(env,role) for role in SCOPES}
    records=[];digests=set()
    for repetition in range(args.repeats):
        for layout,ddl in (LAYOUTS.items() if repetition==0 else reversed(LAYOUTS.items())):
            cmd('createdb','-T','seed','sample')
            try:
                if ddl:
                    sql('sample',ddl+'; ANALYZE alerts')
                uri=db_url('sample',lab)
                index_bytes=int(sql('sample',"SELECT coalesce(pg_relation_size(to_regclass('desk_order')),0)"))
                with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn,conn.cursor() as cur:
                    conn.autocommit=True
                    oracle={}
                    for role,customers in SCOPES.items():
                        for name,field,value in FILTERS:
                            cur.execute(f'SELECT id,customer FROM alerts WHERE customer=ANY(%s) AND {field}=%s AND last_receive_time<=%s::timestamp ORDER BY last_receive_time DESC,id DESC LIMIT 21',(customers,value,joint.CUTOFF))
                            oracle[role+'/'+name]=list(cur)
                for enabled in ((False,True) if repetition==0 else (True,False)):
                    app_env=dict(env,DATABASE_URL=uri,SCALAR_FILTER='on' if enabled else 'off',GUNICORN_CMD_ARGS='--no-control-socket')
                    prof=json.loads(subprocess.check_output([sys.executable,'-I',str(Path(__file__).resolve()),'--plans',str(lab/'candidate')],env=app_env,cwd=lab,text=True,timeout=90))
                    digest=sha256();samples={}
                    with lab_api(lab/'candidate',lab,app_env,admin,uri) as port:
                        for role,customers in SCOPES.items():
                            for name,field,value in FILTERS:
                                key=role+'/'+name
                                assert prof[key]['hint']==(enabled and len(customers)==1)
                                params={'page-size':10, 'as-of':joint.CUTOFF,field:value}
                                for page in range(2):
                                    times=[]
                                    for i in range(args.samples):
                                        status,doc,ms=joint.get(port,tokens[role],params)
                                        expected=oracle[key][page*10:(page+1)*10]
                                        assert status==200 and [(a['id'],a['customer']) for a in doc['alerts']]==expected
                                        assert all(a[field]==value for a in doc['alerts']) and doc['more']==(len(oracle[key])>(page+1)*10)
                                        if i==0:
                                            digest.update(json.dumps([key,page,doc['alerts'],doc['more']],sort_keys=True).encode())
                                        times.append(round(ms,3))
                                    samples[key+'/'+str(page+1)]={'ms':times,'p50':statistics.median(times),'p95':sorted(times)[math.ceil(.95*len(times))-1]}
                                    if not doc['more']: break
                                    params['cursor']=doc['nextCursor']
                    digests.add(digest.hexdigest())
                    assert len(digests)==1,'A full response field, page membership, ordering or lookahead changed'
                    records.append(dict(layout=layout,enabled=enabled,rep=repetition+1,index_bytes=index_bytes,plans=prof,http=samples,digest=digest.hexdigest()))
                    print(f'Verified {layout}, scalar {enabled}, pass {repetition+1}',file=sys.stderr,flush=True)
            finally:
                cmd('dropdb','sample')
    return {'source':source,'postgres':cmd('postgres','--version'),'rows':args.rows,'runs':records}


if __name__=='__main__':
    if len(sys.argv)==3 and sys.argv[1]=='--plans':
        plans(Path(sys.argv[2]));sys.exit()
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',required=True,action='store_true');p.add_argument('--smoke',action='store_true')
    args=p.parse_args();args.rows,args.samples,args.repeats=(3000,1,1) if args.smoke else (100000,8,2)
    with TemporaryDirectory(prefix='fp-filter-') as lab:
        print(json.dumps(matrix(Path(lab),args,experiment=lambda *v:trial(args,*v)),separators=(',',':')))
