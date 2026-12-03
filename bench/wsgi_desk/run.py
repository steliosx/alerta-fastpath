"""Run equivalent Gunicorn/uWSGI worker budgets against simultaneous broad and quiet desks."""
import argparse
from contextlib import closing, contextmanager
from itertools import product
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent/'concurrent_pages'))
import run as pages


@contextmanager
def serve(lab,env,uri,manifest,software,processes,threads):
    # The original application pool belongs to a worker. Set eight total pool slots.
    timeout = 7
    binaries=Path(sys.executable).parent
    with socket.socket() as reserve:
        reserve.bind(('127.0.0.1',0))
        port=reserve.getsockname()[1]
    bind=f'127.0.0.1:{port}'
    if software=='gunicorn':
        kind='sync' if threads==1 else 'gthread'
        argv=[binaries/'gunicorn','--worker-class',kind,'--workers',str(processes),'--threads',str(threads),
              '--bind',bind,'worker:create_app()']
    else:
        argv=[binaries/'uwsgi','--master','--die-on-term','--need-app','--lazy-apps','--single-interpreter',
              '--enable-threads','--threads',str(threads),'--processes',str(processes),'--http-socket',bind,
              '--virtualenv',binaries.parent,'--disable-logging','--wsgi-file',lab/'uwsgi_entry.py']
    cfg=dict(env,DATABASE_URL=uri,LAB_MANIFEST=str(manifest),LAB_POOL_SIZE=str(threads),
             GUNICORN_CMD_ARGS='--no-control-socket',COMBINED='1',PAIRED='1')
    log=lab/(manifest.name+'.log')
    with pages.daemon(list(map(str,argv)),cfg,lab,log) as proc:
        try:
            deadline=monotonic()+45
            while len(list(manifest.glob('*.json')))!=processes:
                if proc.poll() is not None or monotonic()>=deadline:
                    raise RuntimeError(f'{software} did not load all {processes} worker processes')
                sleep(.1)
        except Exception:
            # Only startup diagnostics. This private log can include synthetic database URIs.
            safe=[line for line in log.read_text(errors='replace').splitlines()
                  if 'Error' in line or 'unable' in line or 'Traceback' in line or 'failed' in line]
            print('Startup issues:',software,processes,threads,[line.split('postgresql:')[0][:170] for line in safe[-8:]],file=sys.stderr)
            raise
        records=[json.loads(p.read_text()) for p in manifest.glob('*.json')]
        assert all(r['wheel']==pages.WHEEL and r['pool']==threads and r['parallel']==0 for r in records)
        assert all(r['flags']==[True,True] and r['timeout']==f'{timeout}s' for r in records)
        assert set(r['pid'] for r in records)=={int(p.stem) for p in manifest.glob('*.json')}
        yield port, [r['pid'] for r in records]


def resources(pids):
    pss=0
    ticks=0
    for pid in pids:
        path=Path('/proc')/str(pid)
        raw=next(line for line in (path/'smaps_rollup').read_text().splitlines() if line.startswith('Pss:'))
        pss+=int(raw.split()[1])
        stat=(path/'stat').read_text().split(') ',1)[1].split()
        ticks+=int(stat[11])+int(stat[12])
    return dict(worker_pss_mib=round(pss/1024,2),worker_cpu_s=ticks/os.sysconf('SC_CLK_TCK'))


def experiment(args,lab,env,admin,cmd,sql,baseline_source,driver):
    shutil.copy(HERE/'worker.py',lab/'worker.py')
    (lab/'uwsgi_entry.py').write_text('from worker import create_app\napplication=create_app()\n')
    sql('seed',"ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed',"""CREATE EXTENSION pg_stat_statements;
        CREATE INDEX wsgi_cover ON alerts(customer,status,severity) INCLUDE(last_receive_time);
        CREATE INDEX wsgi_order ON alerts(last_receive_time DESC,id);
        ALTER DATABASE seed SET max_parallel_workers_per_gather=0;
        ALTER DATABASE seed SET statement_timeout='7s';
        VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as f:
        f.write(f"\nCUSTOMER_VIEWS=True\nBASE_URL='https://desk.invalid'\nOAUTH2_CLIENT_ID={pages.joint.AUDIENCE!r}\n"
                "FASTPATH_POOL_SIZE=int(os.environ.get('LAB_POOL_SIZE','1'))\nFASTPATH_PAIRED_COUNTS=True\nFASTPATH_CONSISTENT_FIRST_PAGE=True\n")
    roles={'shared':['large','quiet']*4,'quiet':['quiet']*8}
    tokens={}
    for mix,tenants in roles.items():
        names=[f'wsgi-{mix}-{i}' for i in range(8)]
        pages.joint.SCOPES.update({n:[r] for n,r in zip(names,tenants)})
        tokens[mix]=[pages.joint.token(env,n) for n in names]
    candidates=[('gunicorn',2,4),('uwsgi',8,1),('gunicorn',8,1),('uwsgi',2,4)]
    cells=[]
    pages.WAVES=24
    uri=pages.db_url('seed',lab)
    with closing(pages.psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn,conn.cursor() as cur:
        conn.autocommit=True
        seed=pages.scale.verify_seed(cur,args.rows)
        targets=pages.oracle(cur,args.source)
        for visit in range(2):
            reverse=(args.order=='reverse')!=(visit==1)
            for software,n,t in (reversed(candidates) if reverse else candidates):
                manifest=lab/f'serve-{len(cells)}'
                manifest.mkdir()
                startup=monotonic()
                with serve(lab,env,uri,manifest,software,n,t) as (port,pids):
                    loaded=monotonic()-startup
                    for tenant,cut in product(pages.ROLES,pages.CUTS):
                        pos=roles['shared'].index(tenant)
                        row=pages.http(port,tokens['shared'][pos],tenant,cut,targets[tenant,cut])
                        assert row['status']=='ok'
                        if not targets[tenant,cut]['digest']:
                            targets[tenant,cut]['digest']=row['digest']
                    before=resources(pids)
                    loads=[]
                    work=[('quiet',32),('shared',96),('quiet',96),('shared',32)]
                    for mix,rate in (reversed(work) if reverse else work):
                        outcome=pages.burst(port,tokens[mix],targets,roles[mix],uri,env,cur,8/rate,(True,True))
                        loads.append(dict(outcome,mix=mix,rate=rate))
                    after=resources(pids)
                    cells.append(dict(software=software,processes=n,threads=t,visit=visit+1,position=len(cells),
                                      boot_seconds=round(loaded,3),before=before,after=after,loads=loads))
                print('verified',software,n,t,visit,'successful',sum(l['outcomes']['ok'] for l in loads),file=sys.stderr,flush=True)
                (args.source.parent/'completed-cells.json').write_text(json.dumps(cells))
    versions={s:subprocess.check_output([str(Path(sys.executable).parent/s),'--version'],text=True).strip() for s in ['gunicorn','uwsgi']}
    return dict(harness=driver,product='bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c',wheel=pages.WHEEL,
                software=versions,postgres=cmd('postgres','--version'),order=args.order,seed=seed,results=cells,
                oracles={f'{t}/{c}':{'digest':v['digest'],'total':v['total']} for (t,c),v in targets.items()})


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.add_argument('--source',type=Path,required=True)
    parser.add_argument('--order',choices=('forward','reverse'),required=True)
    args=parser.parse_args()
    args.rows=1000000
    with TemporaryDirectory(prefix='fp-wsgi-') as tmp:
        rpt=pages.matrix(Path(tmp),args,experiment=lambda *a:experiment(args,*a),fixture=pages.scale.page_fixture,fixture_timeout=300)
        print(json.dumps(rpt,separators=(',',':')))
