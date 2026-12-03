"""Verify the qualified, installed pilot wheel through two physical promotions."""
import argparse
from contextlib import closing, ExitStack
from hashlib import sha256
from http.client import HTTPConnection
from importlib.metadata import distribution
import json
from pathlib import Path
import subprocess
import sysconfig
from tempfile import TemporaryDirectory
import time
from zipfile import ZipFile

from ha_capacity import add_lab_options, check_tenant, prepare_lab, switch, wait_pair, wait_replay
from ha_page_placement import digest, expected
from ha_page_diagnostics import initial_rows, reconcile_both
from ha_pilot_actions import denied_control, journal_ack, retries
from ha_sender_burst import PATH, PROFILE
from ha_topology import ROOT, SITES, USER, VOTERS, Topology, http, until
from pool_matrix import row_id

SOURCE = 'bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c'
WHEEL = '3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef'
PAGE = '/alerts?page-size=10&sort-by=lastReceiveTime&to-date=2100-01-01T00:00:00.000Z'
TENANTS = ('east','west')
ROWS = 3000

# This observer attaches only to the database logger. The installed loader's identity
# and the eligibility/fallback decisions remain under application control.
OBSERVER = """
base_factory = create_app
def create_app():
    from flask import g, has_request_context
    from alerta.database.backends.postgres.base import Backend
    from importlib.metadata import distribution
    import json
    dist = distribution('alerta-fastpath')
    assert json.loads(dist.read_text('direct_url.json'))['archive_info']['hashes']['sha256'] == '@WHEEL@'
    app = base_factory()
    original = Backend._log
    def observe(db, cursor, sql, bindings):
        if has_request_context() and isinstance(sql, str):
            statement = ' '.join(sql.split())
            prefixes = [('WITH detail_capability AS', 'sparse'), ('SELECT * FROM alerts WHERE (id ~*', 'ordinary'),
                        ('WITH first_page_counts AS', 'one_page'), ('SELECT severity, status, GROUPING', 'counts'),
                        ('SELECT id, resource, event, environment', 'list')]
            for prefix, tag in prefixes:
                if statement.startswith(prefix):
                    g.pilot_stmts = [*getattr(g,'pilot_stmts',[]),tag]
                    break
        return original(db,cursor,sql,bindings)
    Backend._log = observe
    @app.after_request
    def pilot_proof(response):
        response.headers['X-Pilot-Statements'] = ','.join(getattr(g,'pilot_stmts',[]))
        response.headers['X-Pilot-Wheel'] = '@WHEEL@'
        return response
    return app
"""


class Pilot(Topology):
    def run(self, stack, name, argv, env=None):
        if name == 'a-app1':
            with (self.root/'conf.py').open('a') as f:
                f.write("\nBASE_URL='https://desk.invalid'\nFASTPATH_PAIRED_COUNTS=False\n"
                        "FASTPATH_RECEIPT_ID_DETAIL=FASTPATH_CONSISTENT_FIRST_PAGE=os.environ['LAB_APP'].endswith('app1') if 'LAB_APP' in os.environ else False\n")
            with (self.root/'lab_app.py').open('a') as f:
                f.write(OBSERVER.replace('@WHEEL@',WHEEL))
        super().run(stack,name,argv,env)


def assert_installed(wheel):
    assert sha256(wheel.read_bytes()).hexdigest() == WHEEL
    folder = Path(sysconfig.get_path('purelib')).resolve()
    assert json.loads(distribution('alerta-fastpath').read_text('direct_url.json'))['archive_info']['hashes']['sha256']==WHEEL
    with ZipFile(wheel) as archive:
        files = [p for p in archive.namelist() if p.startswith('alerta/') and not p.endswith('/')]
        assert len(files) > 100
        for name in files:
            assert (folder/name).read_bytes() == archive.read(name), name
    return folder, len(files)


def index_ddl(lab, leader, only_changed=False):
    ddl = subprocess.check_output(['git','-C',ROOT,'show',SOURCE+':sql/receipt-detail-indexes.sql'],text=True)
    ddl = '\n'.join(line for line in ddl.splitlines() if not line.startswith('--'))
    statements = [s for s in ddl.split(';') if s.strip()]
    assert len(statements)==2
    for statement in statements[int(only_changed):]:
        lab.sql(leader, statement)


def submit(lab, leader, ledger, n):
    for tenant in TENANTS:
        record = ledger[tenant]
        value = f'phase-receipt-{n}-{tenant}'
        payload = dict(object=f'pilot-v2-{tenant}', alarm='PhysicalReceiptTest', level='error', receipt=value, sent=value)
        site = SITES[(n+TENANTS.index(tenant)) % 2]
        status, body, worker = http(lab.ports[site,'desk'],'POST',PATH,payload,'Key '+lab.sender_keys[tenant],10)
        assert status==201 and worker.startswith(leader+'-'), (status,worker)
        a=body['alert']
        assert a['id']==body['id'] and a['customer']==tenant and a['text']==a['value']==value
        assert a['resource']==payload['object'] and a['duplicateCount']==len(record['receipts'])
        if record['receipts']:
            assert a['id']==record['parent']
        else:
            record['parent']=a['id']
        received=a['lastReceiveId']
        assert received not in record['receipts']
        record['receipts'].append(received)
        record['text']=value


def reconcile(lab, leader, ledger):
    fence = wait_replay(lab,leader)
    for s in SITES:
        for tenant, r in ledger.items():
            rows=lab.sql(s,'SELECT id,customer,last_receive_id,duplicate_count,text,value FROM alerts WHERE resource=%s',
                         (f'pilot-v2-{tenant}',))
            assert rows==[(r['parent'],tenant,r['receipts'][-1],len(r['receipts'])-1,r['text'],r['text'])], (s,tenant,rows)
    return fence


def get(lab, port, path, tenant):
    trace='196b5459-8512-4022-8001-2a1485324af4'
    with closing(HTTPConnection('127.0.0.1',port,timeout=lab.args.desk_timeout)) as conn:
        conn.request('GET',path,headers={'Authorization':'Key '+lab.sender_keys[tenant],'X-Request-ID':trace})
        resp=conn.getresponse()
        body=json.loads(resp.read())
        assert resp.getheader('X-Pilot-Wheel')==WHEEL and resp.getheader('X-Request-ID')==trace
        return resp.status,body,resp.getheader('X-Fastpath-App'),resp.getheader('X-Pilot-Statements')


def read_contracts(lab, leader, ledger, indexes, label):
    truths={t:expected(lab,leader,t) for t in TENANTS}
    samples=[]
    for t in TENANTS:
        own=ledger[t]
        other=ledger['east' if t=='west' else 'west']
        lookups=[('canonical',own['parent'],200),('latest',own['receipts'][-1],200),('foreign',other['receipts'][-1],404)]
        lookups += [('stale',rec,404) for rec in own['receipts'][:-1] if rec!=own['parent']]
        cases=[('page',PAGE,200)]+[(kind,'/alert/'+rid,status) for kind,rid,status in lookups]
        for kind,path,wanted in cases:
            bodies=set()
            for s in SITES:
                for route in ('desk','app1','app2'):
                    code,body,app,stmts=get(lab,lab.ports[s,route],path,t)
                    assert code==wanted and app.startswith((leader if route=='desk' else s)+'-'),(label,t,path,code,app)
                    if route!='desk':
                        assert app==s+'-'+route
                    optimized=app.endswith('app1')
                    if kind=='page':
                        truth=truths[t]
                        assert body['total']==truth['total'] and body['severityCounts']==truth['severity'] and body['statusCounts']==truth['status']
                        assert len(body['alerts'])==10 and all(r['customer']==t for r in body['alerts'])
                        assert [(r['id'],r['text']) for r in body['alerts']] == list(zip(truth['ids'],truth['texts']))
                        assert stmts == ('one_page' if optimized else 'counts,list'),stmts
                    else:
                        if wanted==200:
                            a=body['alert']
                            assert a['customer']==t and a['id']==own['parent'] and a['lastReceiveId']==own['receipts'][-1]
                            assert a['duplicateCount']==len(own['receipts'])-1 and a['text']==own['text']
                        else:
                            assert 'alert' not in body and body['requestId']=='196b5459-8512-4022-8001-2a1485324af4'
                        expected_path = '' if kind=='canonical' else ('sparse' if optimized and indexes else 'sparse,ordinary' if optimized else 'ordinary')
                        assert stmts==expected_path,(kind,optimized,indexes,expected_path,stmts)
                    hash_value=digest(body)
                    bodies.add(hash_value)
                    samples.append(dict(tenant=t,kind=kind,path=path,site=s,route=route,app=app,status=code,sql=stmts,digest=hash_value))
            assert len(bodies)==1,(label,t,path,'response disagreement')
    return dict(label=label,writer=leader,indexes=indexes,truth=truths,samples=samples)


def run(location,args):
    folder,nfiles=assert_installed(args.wheel)
    lab=Pilot(location,args,application_root=folder,inbound_profile=PROFILE)
    led={t:dict(parent=None,receipts=[]) for t in TENANTS}
    report=dict(wheel=WHEEL,source=SOURCE,installed_files=nfiles,pool=args.pool,blocks=[],switches=[],
                harness=subprocess.check_output(['git','-C',ROOT,'rev-parse','HEAD'],text=True).strip())
    with ExitStack() as stack:
        report['calibration']=lab.start_cluster(stack)
        key=lab.start_apps(stack,args.pool,ROWS)
        report['postgres']=lab.sql('a','SHOW server_version')[0][0]
        locale=lab.sql('a','SELECT datcollate,datctype FROM pg_database WHERE datname=current_database()')[0]
        assert locale==('C','C'),locale
        index_ddl(lab,'a')
        # Give both customers a substantial list; sender rows must later appear at the top.
        lab.sql('a',"UPDATE alerts SET customer='east' WHERE substring(resource FROM 6)::int>1600 AND substring(resource FROM 6)::int%5=0")
        lab.sql('a','VACUUM ANALYZE alerts')
        wait_replay(lab,'a')
        baseline = initial_rows(lab, row_id)
        journal = []
        n=0
        for i,leader in enumerate(('a','b','a')):
            assert wait_pair(lab,leader)==f'{i+1:08X}' and lab.voters()==list(VOTERS)
            check_tenant(lab,key,row_id(ROWS),leader)
            for s in SITES:
                for app in ('app1','app2'):
                    until(lambda: http(lab.ports[s,app],'GET','/management/gtg')[0]==200,'pilot DB ready',processes=lab.procs)
            if i:
                reconcile(lab,leader,led)
                report['blocks'].append(read_contracts(lab,leader,led,True,f'{i}-carried'))
            for _ in range(3 if not i else 2):
                submit(lab,leader,led,n)
                n+=1
            fence=reconcile(lab,leader,led)
            report['blocks'].append(dict(read_contracts(lab,leader,led,True,f'{i}-updated'),fence=fence))
            if i==1:
                lab.sql(leader,'DROP INDEX fastpath_detail_changed_receipt')
                wait_replay(lab,leader)
                report['blocks'].append(read_contracts(lab,leader,led,False,'1-missing-index'))
                index_ddl(lab,leader,only_changed=True)
                wait_replay(lab,leader)
                report['blocks'].append(read_contracts(lab,leader,led,True,'1-rebuilt'))
            if i<2:
                following = 'b' if leader == 'a' else 'a'
                denied = denied_control(lab,key,leader,following,row_id(2000 if i == 0 else 2100))
                zero = time.monotonic()
                change,attempts=switch(lab,leader,following,key,1+i*800,zero,action=journal_ack)
                journal.extend(attempts)
                repeat_reads = retries(lab,key,attempts,following,zero)
                fence = wait_replay(lab,following)
                physical = reconcile_both(lab,baseline,journal,row_id,USER,fence)
                report['switches'].append(dict(facts=change,accepted=sum(a.accepted for a in attempts),
                         confirmed=sum(a.confirmed for a in attempts),denied=denied,retries=repeat_reads,physical=physical))
        report['final_physical'] = reconcile_both(lab,baseline,journal,row_id,USER,wait_replay(lab,'a'))
        report['receipts']=led
    return report


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    add_lab_options(parser)
    parser.add_argument('--pool',choices=('native','pgbouncer'),required=True)
    parser.add_argument('--wheel',type=Path,required=True)
    options=parser.parse_args()
    prepare_lab(parser,options,need_pgbouncer=options.pool=='pgbouncer')
    with TemporaryDirectory(prefix='installed-pilot-ha-') as private:
        result = run(Path(private),options)
        print(json.dumps(result,separators=(',',':')))
        assert result['final_physical']['valid'] and all(s['physical']['valid'] for s in result['switches'])
