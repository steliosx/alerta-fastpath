"""Check incomplete/nonmatching migrations, alternate collation and small database crossover."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import psycopg2

sys.path.insert(0,str(Path(__file__).resolve().parent))
from run import setup,fixtures,db_url,auth,verify,server,indexes,matrix,CANDIDATE,req,must
from wide import measure as measure_wide


def qualify(args,lab,env,admin,cmd,sql,base,driver):
    setup(lab,sql)
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed','CREATE EXTENSION pg_stat_statements')
    uri=db_url('seed',lab)
    with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn:
        conn.autocommit=True
        with conn.cursor() as cur:
            candidates=fixtures(cur)
            cases={n:candidates[n] for n in ('hot-primary','latest-receipt','stale-or-missing','ambiguous-equal-receipt')}
            keys={'east':auth(env,'east')}
            predicates={}
            if args.rows==1000:
                for name,statement in (
                     ('fastpath_detail_unusual_id',"CREATE INDEX fastpath_detail_unusual_id ON alerts(lower(resource)) WHERE status='closed'"),
                     ('fastpath_detail_changed_receipt',"CREATE INDEX fastpath_detail_changed_receipt ON alerts(lower(event)) WHERE status='closed'")):
                    cur.execute(statement)
                with server(lab,env,uri,args.rig,'candidate',True) as port:
                    predicates['same-names-wrong-definitions']=verify(port,keys,cur,cases,'candidate',True,'wrong',{},0,2)
                cur.execute('DROP INDEX fastpath_detail_unusual_id,fastpath_detail_changed_receipt')
            shapes=indexes(cur,'sparse')
            cur.execute('VACUUM ANALYZE alerts')
            data=[]
            hashes={}
            for visit,flag in enumerate((False,True,True,False)):
                with server(lab,env,uri,args.rig,'candidate',flag) as port:
                    measured=verify(port,keys,cur,cases,'candidate',flag,'sparse',hashes,visit%2,8)
                data.append(dict(enabled=flag,visit=visit+1,cases=measured))
            if args.rows==1000:
                cur.execute('ALTER TABLE alerts ENABLE ROW LEVEL SECURITY')
                with server(lab,env,uri,args.rig,'candidate',True) as port:
                    predicates['row-security-table']=verify(port,keys,cur,cases,'candidate',True,'row-security',{},0,2)
                cur.execute('ALTER TABLE alerts DISABLE ROW LEVEL SECURITY')
                cur.execute("ALTER TABLE alerts ALTER COLUMN last_receive_id TYPE text COLLATE pg_catalog.ucs_basic")
                with server(lab,env,uri,args.rig,'candidate',True) as port:
                    predicates['different-column-collation']=verify(port,keys,cur,cases,'candidate',True,'other-collation',{},0,2)
            wide=measure_wide(lab,env,uri,args.rig,cur,keys,cases) if args.rows==10000 else None
            return dict(rows=args.rows+15,driver=driver,candidate=CANDIDATE,postgres=cmd('postgres','--version'),
                        shapes=shapes,negative=predicates,results=data,wide=wide)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',required=True,action='store_true')
    p.add_argument('--rig',required=True,type=Path)
    args=p.parse_args()
    retained=[]
    for n in (100,1000,10000):
        args.rows=n
        with TemporaryDirectory(prefix='fp-alias-small-') as lab:
            retained.append(matrix(Path(lab),args,experiment=lambda *v:qualify(args,*v)))
    print(json.dumps(retained,separators=(',',':')))
