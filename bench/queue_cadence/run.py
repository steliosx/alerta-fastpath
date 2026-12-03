"""Compare first-page contracts and count refresh cadences with independent scoped row checks."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime
from hashlib import sha256
from http.client import HTTPConnection
from itertools import product
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'concurrent_pages'))
import run as pages

sys.path.insert(0,str(HERE))
import independent

SOURCE = 'bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c'
MODES = ('full', 'eighth', 'each', 'rows')
WAVES = 24
ROLES = ('large', 'quiet') * 4


def encoded(obj):
    return sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()


def iso(dt):
    return dt.isoformat(timespec='microseconds') + 'Z' if dt is not None else None


def request(port, token, path, params):
    with closing(HTTPConnection('127.0.0.1', port, timeout=9)) as conn:
        conn.request('GET', path + '?' + urlencode(params), headers={'Authorization':'Bearer ' + token})
        response = conn.getresponse()
        body = response.read(1048577)
        assert response.status == 200 and len(body) < 1048577, (path, response.status)
    return json.loads(body), len(body)


def check_queue(port, token, target, cut):
    params = {'as-of': pages.CUTS[cut], 'page-size': 10}
    data, size = request(port, token, '/alerts/queue', params)
    assert set(data) == {'status', 'asOf', 'alerts', 'more', 'nextCursor'}
    assert data['status'] == 'ok' and data['more'] is True and data['nextCursor']
    assert data['asOf'] == target['cutoff'] and data['alerts'] == target['projection']
    return encoded(data['alerts']), size


def check_counts(port, token, target, cut):
    data, size = request(port, token, '/alerts/queue/count', {'as-of': pages.CUTS[cut]})
    assert data == dict(asOf=target['cutoff'], status='ok', total=target['total'],
                        severityCounts=target['severity'], statusCounts=target['status'])
    return size


def counts_due(mode, wave, tab):
    return mode in ('full', 'each') or (mode == 'eighth' and (wave + tab) % 8 == 0)


def load(port, tokens, targets, cur, rate, mode):
    cur.execute('SELECT pg_stat_statements_reset()')
    origin = monotonic() + .08
    def elapsed():
        return round((monotonic()-origin)*1000, 3)

    def one(meta):
        tab, role, cut = (meta[k] for k in ('tab', 'role', 'cut'))
        target = targets[role, cut]
        if mode == 'full':
            row = pages.http(port, tokens[tab], role, cut, target)
            assert row['status'] == 'ok' and row['digest'] == target['digest']
            rows_ms = elapsed()
            return dict(status='ok', rows_ms=rows_ms, finish_ms=rows_ms, digest=row['digest'],
                        bytes=row['bytes'], row_bytes=row['bytes'], counted=True)
        digest, size = check_queue(port, tokens[tab], target, cut)
        rows_ms = elapsed()
        count_bytes = check_counts(port, tokens[tab], target, cut) if meta['scheduled_count'] else 0
        return dict(status='ok', rows_ms=rows_ms, finish_ms=elapsed(), digest=digest,
                    bytes=size + count_bytes, row_bytes=size, counted=bool(count_bytes))

    results, pending = [], {}
    with ThreadPoolExecutor(8) as clients:
        for wave in range(WAVES):
            for tab, offset in enumerate(pages.OFFSETS):
                due = wave*8/rate + offset
                sleep(max(0, origin + due - monotonic()))
                meta = dict(tab=tab, wave=wave, role=ROLES[tab], cut='earlier' if (wave//8+tab)%2==0 else 'full',
                            offer_ms=round(due*1000, 3), scheduled_count=counts_due(mode, wave, tab))
                if tab in pending and not pending[tab].done():
                    results.append((meta, None))
                    continue
                job = clients.submit(one, meta)
                pending[tab] = job
                results.append((meta, job))
        rows = [dict(meta, **(job.result() if job is not None else {'status':'skipped_busy_tab'})) for meta, job in results]
    cur.execute('SELECT query,calls FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())')
    sql = {'full':0, 'queue':0, 'counts':0}
    for text, calls in cur:
        norm = ' '.join(text.split())
        if norm.startswith('WITH first_page_counts AS'):
            sql['full'] += calls
        elif norm.startswith('SELECT id, resource, event, environment, severity, status, service, customer, duplicate_count AS'):
            sql['queue'] += calls
        elif 'GROUP BY severity, status' in norm and 'SUM(n)' in norm:
            sql['counts'] += calls
    ok = [r for r in rows if r['status']=='ok']
    expected = {'full':len(ok) if mode=='full' else 0, 'queue':len(ok) if mode!='full' else 0,
                'counts':sum(r['counted'] for r in ok) if mode!='full' else 0}
    assert expected == sql, (mode,sql,expected)
    return dict(mode=mode,rate=rate,samples=rows,sql=sql)


def experiment(args, lab, env, admin, cmd, sql, base, driver):
    shutil.copy(HERE.parent/'concurrent_pages/worker.py', lab/'worker.py')
    sql('seed', "ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed', """CREATE EXTENSION pg_stat_statements;
        CREATE INDEX cadence_counts ON alerts(customer,status,severity) INCLUDE(last_receive_time);
        CREATE INDEX cadence_order ON alerts(last_receive_time DESC,id);
        CREATE INDEX cadence_tenant_order ON alerts(customer,last_receive_time DESC,id DESC);
        ALTER DATABASE seed SET max_parallel_workers_per_gather=0;
        ALTER DATABASE seed SET statement_timeout='7s';
        VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as f:
        f.write(f"\nCUSTOMER_VIEWS=True\nBASE_URL='https://desk.invalid'\nOAUTH2_CLIENT_ID={pages.joint.AUDIENCE!r}\n"
                "FASTPATH_POOL_SIZE=4\nFASTPATH_PAIRED_COUNTS=True\nFASTPATH_CONSISTENT_FIRST_PAGE=True\n")
    names = [f'count-desk-{n}' for n in range(8)]
    pages.joint.SCOPES.update({name:[role] for name,role in zip(names,ROLES)})
    tokens = [pages.joint.token(env,name) for name in names]
    uri = pages.db_url('seed',lab)
    with closing(pages.psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn, conn.cursor() as cur:
        conn.autocommit=True
        seed=pages.scale.verify_seed(cur,args.rows)
        targets=pages.oracle(cur,args.source)
        for (role,cut),target in targets.items():
            cur.execute("""SELECT id,resource,event,environment,severity,status,service,customer,duplicate_count,
                                  last_receive_time,update_time FROM alerts
                           WHERE customer=%s AND last_receive_time<=%s::timestamp
                           ORDER BY last_receive_time DESC,id DESC LIMIT 10""",(role,pages.CUTS[cut]))
            fields=('id','resource','event','environment','severity','status','service','customer','duplicateCount','lastReceiveTime','updateTime')
            projected=[dict(zip(fields,(*r[:9],iso(r[9]),iso(r[10])))) for r in cur.fetchall()]
            assert [r['id'] for r in projected] == [r[0] for r in target['rows']]
            target.update(projection=projected,cutoff=iso(datetime.fromisoformat(pages.CUTS[cut].removesuffix('Z'))))
        manifest=lab/'settings'
        manifest.mkdir()
        with pages.server(lab,env,uri,manifest,True,True,0) as port:
            for (role,cut), target in targets.items():
                token=tokens[ROLES.index(role)]
                resp=pages.http(port,token,role,cut,target)
                assert resp['status']=='ok'
                if target['digest'] is None:
                    target['digest']=resp['digest']
                check_queue(port,token,target,cut)
                check_counts(port,token,target,cut)
            # A COUNT saved by the desk stays old until refreshed; new HTTP counts observe the committed change.
            role='quiet'
            token=tokens[ROLES.index(role)]
            target=targets[role,'full']
            cur.execute('SELECT id,status FROM alerts WHERE customer=%s ORDER BY last_receive_time ASC LIMIT 1',(role,))
            ident, original=cur.fetchone()
            changed='ack' if original!='ack' else 'open'
            original= str(original)
            cur.execute('UPDATE alerts SET status=%s WHERE id=%s',(changed,ident))
            fresh,_=request(port,token,'/alerts/queue/count',{'as-of':pages.CUTS['full']})
            status=dict(target['status'])
            status[original]-=1
            if status[original]==0:
                del status[original]
            status[changed]=status.get(changed,0)+1
            assert fresh['statusCounts']==status and fresh['total']==target['total'] and fresh['severityCounts']==target['severity']
            check_queue(port,token,target,'full')
            cur.execute('UPDATE alerts SET status=%s WHERE id=%s',(original,ident))
            check_counts(port,token,target,'full')
            freshness=dict(customer=role,id=ident,original=target['status'],changed=fresh['statusCounts'],restored=True)
            replay=independent.proof(port,tokens,targets,check_counts)
            cells=[]
            for visit in range(2):
                reverse=(args.order=='reverse')!=(visit==1)
                for mode in (('rows','detached','eighth') if reverse else ('eighth','detached','rows')):
                    rate=96
                    cell=independent.load({'queue':check_queue,'count':check_counts,'offsets':pages.OFFSETS},port,tokens,targets,cur,mode)
                    cells.append(dict(visit=visit+1,**cell))
                    print('qualified',visit+1,mode,rate,cell['sql'],file=sys.stderr,flush=True)
                    (args.source.parent/'completed-cells.json').write_text(json.dumps(cells))
        oracles={f'{r}/{c}':dict(full=t['digest'],queue=encoded(t['projection']),total=t['total']) for (r,c),t in targets.items()}
    return dict(source=SOURCE,wheel=pages.WHEEL,fixture=driver,seed=seed,order=args.order,oracles=oracles,
                freshness=freshness,generation_proof=replay,postgres=cmd('postgres','--version'),results=cells)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',required=True,action='store_true')
    parser.add_argument('--source',type=Path,required=True)
    parser.add_argument('--order',choices=('forward','reverse'),required=True)
    args=parser.parse_args()
    args.rows=1000000
    with TemporaryDirectory(prefix='fp-count-cadence-') as tmp:
        run=pages.matrix(Path(tmp),args,experiment=lambda *a:experiment(args,*a),fixture=pages.scale.page_fixture,fixture_timeout=300)
        print(json.dumps(run,separators=(',',':')))
