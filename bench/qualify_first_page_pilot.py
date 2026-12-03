"""Qualify the installed pilot's combined PostgreSQL count/page path and its fallbacks over HTTP."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.parse import urlencode
from uuid import UUID

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
import essential_receivers
from filtered_queue_admission import install
import multi_customer_queue as joint
from operator_browser import lab_api
from pool_matrix import ROOT, command, db_url, matrix

PRODUCT = '8a3dc6ee93218a8cb7a207516fdb227d637d58c6'
CANARY = 'page-canary'
SCOPES = {'east': ['east'], 'west': ['west'], 'absent': ['unknown']}
OPTIONS = {'defaults': (False, False), 'only_paired': (False, True),
           'only_page': (True, False), 'both': (True, True)}
# Whole-page results use a unique last_receive_time order. Unordered/request-specific
# controls match only the canary, so equality never relies on unspecified ordering.
CASES = (
    ('selected', {'sort-by': 'lastReceiveTime'}, True),
    ('composite', {'sort-by': ['lastReceiveTime', 'resource']}, True),
    ('selective', {'sort-by': 'lastReceiveTime', 'resource': CANARY}, True),
    ('empty', {'sort-by': 'lastReceiveTime', 'resource': 'missing'}, True),
    ('no_explicit_sort', {'resource': CANARY}, False),
    ('resource_sort', {'sort-by': 'resource', 'resource': CANARY}, False),
    ('severity_sort', {'sort-by': ['severity', 'resource'], 'resource': CANARY}, False),
    ('reverse_time', {'sort-by': '-lastReceiveTime', 'resource': CANARY}, False),
    ('page_two', {'sort-by': 'lastReceiveTime', 'page': 2}, False),
    ('size_101', {'sort-by': 'lastReceiveTime', 'page-size': 101}, False),
    ('raw_and_history', {'resource': CANARY, 'sort-by': 'lastReceiveTime',
                         'show-raw-data': 'yes', 'show-history': 'yes'}, False),
    ('raw_only', {'resource': CANARY, 'sort-by': 'lastReceiveTime', 'show-raw-data': '1'}, True),
    ('history_only', {'resource': CANARY, 'sort-by': 'lastReceiveTime', 'show-history': '1'}, True),
)


def git(*args):
    return subprocess.check_output(['git', '-C', ROOT, *args])


def http(port, auth, path='/alerts', params=None, *, marker=None, body=None):
    headers = {'Authorization': auth, 'Accept': 'application/json'}
    if marker:
        headers['X-Qualification-Step'] = marker
    if body is not None:
        headers['Content-Type'] = 'application/json'
    if params:
        path += '?' + urlencode(params, doseq=True)
    with closing(HTTPConnection('127.0.0.1', port, timeout=18)) as conn:
        conn.request('POST' if body is not None else 'GET', path, headers=headers,
                     body=json.dumps(body).encode() if body is not None else None)
        response = conn.getresponse()
        raw = response.read(2*1024*1024 + 1)
        if len(raw) > 2*1024*1024:
            raise ValueError('Response exceeded the fixture limit')
        return response.status, json.loads(raw)


def normalized_statements(cur):
    cur.execute('''SELECT query,calls FROM pg_stat_statements
                    WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())''')
    result = Counter()
    for query, calls in cur:
        text = ' '.join(query.split())
        if text.startswith('WITH first_page_counts AS'):
            kind = 'combined'
        elif text.startswith('SELECT severity, status, GROUPING'):
            kind = 'separate_counts'
        elif (text.startswith(('SELECT id, resource, event, environment', 'SELECT * FROM alerts')) and
              'ORDER BY' in text and 'LIMIT' in text):
            result['separate_rows'] += calls
            continue
        else:
            continue
        kind += '_paired' if 'SUM(n)' in text else '_ordinary'
        result[kind] += calls
    return dict(result)


def validate_docs(port, tokens, cur, mode, static):
    combined, paired = OPTIONS[mode]
    stats = {}
    for role, customers in SCOPES.items():
        for name, params, eligible in CASES:
            query = {'to-date': joint.CUTOFF, 'page-size': 10, **params}
            role_key = role+'/'+name
            cur.execute('''SELECT id,resource,status,severity FROM alerts WHERE customer=ANY(%s)
                           AND last_receive_time<=%s::timestamp ORDER BY last_receive_time DESC''',
                        (customers, joint.CUTOFF))
            rows = [r for r in cur.fetchall() if not query.get('resource') or r[1] == query['resource']]
            start = (int(query.get('page', 1))-1)*query['page-size']
            expected = rows[start:start+query['page-size']]
            cur.execute('SELECT pg_stat_statements_reset()')
            code, doc = http(port, tokens[role], params=query)
            stmt = normalized_statements(cur)
            suffix = '_paired' if paired else '_ordinary'
            # Even an empty legacy page performs its page lookup.
            want = {'combined'+suffix: 1} if combined and eligible else {'separate_counts'+suffix: 1, 'separate_rows': 1}
            assert stmt == want, (mode,role_key,stmt,want)
            assert code == 200 and doc['status'] == 'ok' and doc['total'] == (len(rows) if expected else 0)
            assert doc['statusCounts'] == dict(Counter(r[2] for r in rows))
            assert doc['severityCounts'] == dict(Counter(r[3] for r in rows))
            assert [a['id'] for a in doc['alerts']] == [r[0] for r in expected]
            for a in doc['alerts']:
                assert a['customer'] in customers
                assert a['rawData'] == ('raw-'+a['resource'] if 'show-raw-data' in query else None)
                assert [h['text'] for h in a['history']] == (['fixture history'] if 'show-history' in query else [])
            if not doc['alerts']:
                assert doc.pop('lastTime')
            digest = sha256(json.dumps(doc,sort_keys=True,separators=(',',':')).encode()).hexdigest()
            assert static.setdefault(role_key,digest) == digest, ('public contract changed',mode,role_key)
            stats[role_key] = stmt
    return stats


def wait_for(path, future=None):
    limit = monotonic()+9
    while not path.exists():
        if future and future.done():
            future.result()
            raise RuntimeError('Request completed before the marked read')
        if monotonic() > limit:
            raise TimeoutError('Missing '+path.suffix+' signal')
        sleep(.01)


def transitions(port, tokens, cur, gates, combined):
    query = {'resource': CANARY, 'status': 'open', 'sort-by': 'lastReceiveTime', 'to-date': joint.CUTOFF}
    out = {}
    for name in ('transfer','closure'):
        cur.execute("UPDATE alerts SET customer='east', status='open' WHERE resource=%s RETURNING id",(CANARY,))
        ident = cur.fetchone()[0]
        assert http(port,tokens['west'],'/alert/'+ident)[0] == 404
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(http,port,tokens['east'],params=query,marker=name)
            try:
                wait_for(gates/(name+'.read'),pending)
                if name == 'transfer':
                    cur.execute('UPDATE alerts SET customer=%s WHERE id=%s',('west',ident))
                else:
                    cur.execute('UPDATE alerts SET status=%s WHERE id=%s',('closed',ident))
            finally:
                (gates/(name+'.release')).touch()
            code, doc = pending.result()
        got = [len(doc['alerts']),sum(doc['statusCounts'].values()),doc['total']]
        assert code == 200 and got == ([1,1,1] if combined else [0,1,0]), (name,got)
        assert all(a['id']==ident and a['customer']=='east' and a['status']=='open' for a in doc['alerts'])
        fresh = http(port,tokens['east'],params=query)[1]
        assert fresh['total']==0 and not fresh['alerts'] and not fresh['statusCounts']
        if name == 'transfer':
            assert http(port,tokens['east'],'/alert/'+ident)[0] == 404
            found = http(port,tokens['west'],params=query)[1]
            assert found['total']==1 and found['alerts'][0]['customer']=='west'
        else:
            assert http(port,tokens['west'],'/alert/'+ident)[0] == 404
            found = http(port,tokens['east'],params=dict(query,status='closed'))[1]
            assert found['total']==1 and found['alerts'][0]['status']=='closed'
        out[name] = dict(inflight_rows_count_total=got, east_open_after=0, newly_matching_scope=1,
                         foreign_point_status=404)
    return out


def deferred(port, tokens, sender, cur, gates):
    seen, parent = [], None
    packet = {'object': {'name': 'async-site-target'}, 'alarm': 'Nightly', 'state': 'Error'}
    for n in range(2):
        code, doc = http(port,'Key '+sender,'/webhooks/generic/veeam',body=packet)
        assert code==201 and doc['status']=='ok'
        alert = doc['alert']
        receipt = str(UUID(alert['lastReceiveId']))
        assert alert['customer']=='east' and alert['duplicateCount']==n and receipt not in seen
        parent = parent or alert['id']
        assert alert['id']==parent and http(port,tokens['west'],'/alert/'+parent)[0] == 404
        gate, result = gates/(receipt+'.release'), gates/(receipt+'.result')
        assert not gate.exists() and not result.exists()
        gate.touch()
        wait_for(result)
        expected = [parent,'east',receipt,n]
        assert json.loads(result.read_text()) == expected
        cur.execute('SELECT id,customer,last_receive_id,duplicate_count FROM alerts WHERE id=%s',(parent,))
        assert list(cur.fetchone()) == expected
        seen.append(receipt)
    return dict(distinct_receipts=len(set(seen)), persisted_parents=1, final_duplicate_count=1,
                post_response_consumer_reads=2,foreign_point_status=404)


def qualify(args, lab, env, admin, cmd, sql, baseline, driver):
    site, wheel = install(lab, PRODUCT)
    plug = lab/'plugin'
    shutil.copytree(ROOT/'bench/site_deferred_probe',plug)
    wheels = lab/'plugin_wheels'
    wheels.mkdir()
    pip = [sys.executable,'-m','pip']
    subprocess.run([*pip,'wheel','--no-index','--no-deps','--no-build-isolation','--wheel-dir',wheels,plug],
                   stdout=sys.stderr,check=True)
    plugin_wheel, = wheels.glob('*.whl')
    subprocess.run([*pip,'install','--no-index','--no-deps','--target',site,plugin_wheel],stdout=sys.stderr,check=True)
    sql('seed',"ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed',"""CREATE EXTENSION pg_stat_statements;
        UPDATE alerts SET resource='page-canary' WHERE resource='node-1';
        UPDATE alerts SET customer=CASE WHEN resource='page-canary' THEN 'east' WHEN substring(resource FROM 6)::int%2=1 THEN 'east' ELSE 'west' END,
            raw_data='raw-'||resource,history=ARRAY[ROW(id,event,severity,status,value,'fixture history','severity',create_time,'fixture',60)::history];
        VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as cfg:
        cfg.write(f"\nCUSTOMER_VIEWS=True\nBASE_URL='https://desk.invalid'\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\n"
                  f"FASTPATH_INBOUND_PROFILES={essential_receivers.PROFILE!r}\n"
                  "PLUGINS=['remote_ip','reject','heartbeat','blackout','forwarder','deferred_page_probe']\n"
                  "if os.environ.get('LAB_OPTIONS','defaults')!='defaults':\n"
                  "    FASTPATH_CONSISTENT_FIRST_PAGE=os.environ['LAB_OPTIONS'] in ('only_page','both')\n"
                  "    FASTPATH_PAIRED_COUNTS=os.environ['LAB_OPTIONS'] in ('only_paired','both')\n")
    entry = lab/'lab_app.py'
    factory = entry.read_text()
    assert factory.count('    return app')==1
    entry.write_text(factory.replace('    return app','    from first_page_qualification_worker import instrument\n    instrument(app)\n    return app'))
    shutil.copy(ROOT/'bench/first_page_qualification_worker.py',lab)
    joint.SCOPES.update(SCOPES)
    tokens = {k:'Bearer '+joint.token(env,k) for k in SCOPES}
    sender = command([str(Path(sys.executable).parent/'alertad'),'key','--force','--username','bench@example.invalid',
                      '--scope','write:webhooks','--scope','read:alerts','--customer','east','--duration','10800'],
                     dict(env,DATABASE_URL=db_url('seed',lab),PYTHONPATH=str(site)),lab)
    runs, static = {}, {}
    for mode,(combined,paired) in OPTIONS.items():
        gates = lab/mode
        gates.mkdir()
        cmd('createdb','-T','seed','sample')
        uri = db_url('sample',lab)
        local = dict(env,LAB_BARRIERS=str(gates),LAB_OPTIONS=mode,GUNICORN_CMD_ARGS='--no-control-socket')
        try:
            with closing(psycopg2.connect(uri,user=env['PGUSER'],password=env['PGPASSWORD'])) as conn, conn.cursor() as cur:
                conn.autocommit=True
                with lab_api(site,lab,local,admin,uri) as port:
                    loaded = json.loads((gates/'loaded.json').read_text())
                    assert loaded['wheel_sha256']==wheel
                    assert loaded['site_module_sha256']==sha256((plug/'site_deferred_probe.py').read_bytes()).hexdigest()
                    assert loaded['options']=={'FASTPATH_CONSISTENT_FIRST_PAGE':combined,'FASTPATH_PAIRED_COUNTS':paired}
                    assert all(sha256(git('show',PRODUCT+':'+path)).hexdigest()==digest for path,digest in loaded['files'].items())
                    run = dict(served=loaded, statements=validate_docs(port,tokens,cur,mode,static))
                    run['concurrent']=transitions(port,tokens,cur,gates,combined)
                    if mode=='both':
                        run['site_deferred']=deferred(port,tokens,sender,cur,gates)
                    runs[mode]=run
            print('passed profile '+mode,file=sys.stderr,flush=True)
        finally:
            cmd('dropdb','sample')
    # The original end-to-end receiver fixture supplies independent synthetic keys,
    # verifies the real HTTPS sink and SQL final state, and runs on its own seed clone.
    gates = lab/'essential'
    gates.mkdir()
    local = dict(env,LAB_BARRIERS=str(gates),LAB_OPTIONS='both',GUNICORN_CMD_ARGS='--no-control-socket')
    essential = essential_receivers.run(args,lab,local,admin,cmd,sql,baseline,PRODUCT,serving_package=site)
    assert json.loads((gates/'loaded.json').read_text())==runs['both']['served']
    return dict(application=PRODUCT,application_tree=git('rev-parse',PRODUCT+':alerta').decode().strip(),
                harness=driver,postgres=cmd('postgres','--version'),wheel_sha256=wheel,
                plugin_wheel_sha256=sha256(plugin_wheel.read_bytes()).hexdigest(),rows=args.rows,
                static_response_sha256=static,profiles=runs,essential_receivers=essential)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',required=True,action='store_true')
    args=parser.parse_args()
    if not __debug__:
        raise RuntimeError('Qualification requires enabled assertions')
    args.rows,args.repetitions=1000,1
    os.environ['SOURCE_DATE_EPOCH']='1796256000'
    with TemporaryDirectory(prefix='fp-page-') as folder:
        evidence=matrix(Path(folder),args,experiment=lambda *v:qualify(args,*v))
        print(json.dumps(evidence,sort_keys=True,separators=(',',':')))
