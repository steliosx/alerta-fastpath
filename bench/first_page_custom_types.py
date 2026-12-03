"""Read before/after exact installed wheels on one disposable pre-existing enum schema."""
import argparse
from contextlib import closing
from pathlib import Path
import json
import sys
from tempfile import TemporaryDirectory

import psycopg2

sys.path.insert(0,str(Path(__file__).resolve().parent))
from count_page_tail_risk import get, require, serve
from filtered_queue_admission import install
import multi_customer_queue as joint
from pool_matrix import db_url, matrix

PREVIOUS='995739cf79ef7fc148889c4601f63e59f647cdb8'
FIXED='981d79156a5aa6af3fffa62d455322ab1194c180'


def run(lab,env,admin,cmd,sql,unused,driver):
    products={sha:install(lab,sha) for sha in (PREVIOUS,FIXED)}
    with (lab/'conf.py').open('a') as f:
        f.write(f"\nCUSTOMER_VIEWS=True\nBASE_URL='https://desk.invalid'\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\n"
                "FASTPATH_CONSISTENT_FIRST_PAGE=os.environ.get('ONE_PAGE')=='on'\n")
    sql('seed',"""UPDATE alerts SET customer=CASE WHEN n=1 THEN 'legacy-null' WHEN n%4=0 THEN 'west' ELSE 'east' END,
          severity=CASE WHEN n=1 THEN NULL WHEN n%3=0 THEN 'critical' ELSE 'normal' END,
          status=CASE WHEN n=1 THEN NULL WHEN n%5=0 THEN 'ack' ELSE 'open' END
       FROM (SELECT id AS ref,substring(resource FROM 6)::int n FROM alerts) k WHERE id=ref;
       CREATE TYPE lab_severity AS ENUM ('critical','normal');
       CREATE TYPE lab_status AS ENUM ('open','ack');
       ALTER TABLE alerts ALTER COLUMN severity TYPE lab_severity USING severity::lab_severity,
                          ALTER COLUMN status TYPE lab_status USING status::lab_status;
       VACUUM ANALYZE alerts;""")
    uri=db_url('seed',lab)
    roles=('east','west','legacy-null','absent')
    joint.SCOPES.update({role:[role] for role in roles})
    tokens={r:joint.token(env,r) for r in roles}
    truth={}
    with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn,conn.cursor() as cur:
        for role in roles:
            cur.execute('SELECT severity::text,status::text,count(*) FROM alerts WHERE customer=%s GROUP BY 1,2',(role,))
            sevs,states={},{}
            for sev,st,n in cur:
                sk='null' if sev is None else sev
                tk='null' if st is None else st
                sevs[sk]=sevs.get(sk,0)+n
                states[tk]=states.get(tk,0)+n
            cur.execute('SELECT id FROM alerts WHERE customer=%s ORDER BY last_receive_time DESC LIMIT 10',(role,))
            truth[role]=(sevs,states,[r[0] for r in cur])
    seen={}
    for sha,(product,wheel) in products.items():
        seen[sha]={'wheel_sha256':wheel,'methods':{}}
        for flag in (False,True):
            arm={}
            with serve(product,lab,dict(env,ONE_PAGE='on' if flag else 'off'),uri) as port:
                for role in roles:
                    code,body,_,_=get(port,tokens[role],{'sort-by':'lastReceiveTime','page-size':10})
                    sevs,states,ids=truth[role]
                    require(code==200 and all(r['customer']==role for r in body['alerts'])
                            and [r['id'] for r in body['alerts']]==ids,'HTTP result or scope')
                    exact=(body['severityCounts']==sevs and body['statusCounts']==states and body['total']==sum(sevs.values()))
                    if sha==FIXED or not flag:
                        require(exact,'Expected correct enum counts on ordinary or repaired path')
                    arm[role]=dict(actual_severity=body['severityCounts'],expected_severity=sevs,
                                   actual_status=body['statusCounts'],expected_status=states,total=body['total'],exact=exact)
            seen[sha]['methods']['combined' if flag else 'ordinary']=arm
    require(not seen[PREVIOUS]['methods']['combined']['east']['exact'],'Historical counterexample disappeared')
    return dict(harness=driver,postgres=cmd('postgres','--version'),rows=1000,versions=seen)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',required=True,action='store_true')
    args=p.parse_args();args.rows=1000
    with TemporaryDirectory(prefix='fp-public-enum-') as lab:
        print(json.dumps(matrix(Path(lab),args,experiment=lambda *a:run(*a)),separators=(',',':')))
