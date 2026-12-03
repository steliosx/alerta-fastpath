"""Verify installed Fastpath wheels, index admission, scoped continuations and receiver write cost."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parent))
import multi_customer_queue as joint
from essential_receivers import PROFILE
from operator_browser import lab_api
from operator_shift import request
from pool_matrix import ROOT, command, db_url, matrix

CONTROL = '981e7fe3a5019eed14af5e8c56e6bf3b564c996e'
CANDIDATE = 'aea59a1406dc06f92dcb033de2ce33dd7634fd5c'
TAIL = 'last_receive_time DESC, id DESC'
DDL = {'global': f'({TAIL})', 'status': f'(customer, status, {TAIL})',
       'severity': f'(customer, severity, {TAIL})'}
LAYOUTS = (('global',), ('global', 'status'), ('global', 'severity'), ('global', 'status', 'severity'))
SCOPES = {'large': ['large'], 'small': ['small'], 'shared': ['large', 'small']}
CASES = (('status', 'open'), ('status', 'ack'), ('status', 'absent'),
         ('severity', 'normal'), ('severity', 'critical'))


def install(lab, commit):
    dest = lab/commit
    src, wheels, site = dest/'source', dest/'dist', dest/'installed'
    src.mkdir(parents=True)
    wheels.mkdir()
    archive = dest/'src.tar'
    subprocess.run(['git', '-C', ROOT, 'archive', '-o', archive, commit], check=True)
    with tarfile.open(archive) as bundle:
        bundle.extractall(src, filter='data')
    pip = [sys.executable, '-m', 'pip']
    subprocess.run([*pip, 'wheel', '--no-index', '--no-deps', '--no-build-isolation',
                    '--wheel-dir', wheels, src], stdout=sys.stderr, check=True)
    wheel, = wheels.glob('*.whl')
    subprocess.run([*pip, 'install', '--no-index', '--no-deps', '--target', site, wheel],
                   stdout=sys.stderr, check=True)
    return site, sha256(wheel.read_bytes()).hexdigest()


def inspect_wheel(site):
    sys.path.insert(0, str(site))
    from alerta.app import db
    from alerta.fastpath import create_app
    from alerta.views.queue import _filtered_query
    from flask import g
    from werkzeug.datastructures import MultiDict
    app = create_app()
    result = {}
    with app.test_request_context('/'):
        for role, customers in SCOPES.items():
            g.customers = customers
            for field in ('status', 'severity'):
                query = _filtered_query(MultiDict(), {field: ['open' if field == 'status' else 'normal']},
                                        joint.CUTOFF, ordered_page=True)
                with patch.object(db, '_fetchall', return_value=[]) as sql:
                    db.get_operator_queue(query, 11)
                statement, bind = sql.call_args.args
                assert 'customer=ANY(%(customers)s)' in statement and bind['customers'] == customers
                result[role+'/'+field] = '_queue_single_customer' in bind
    print(json.dumps({'admitted': sorted(app.extensions.get('fastpath.filtered_queue_fields', ())), 'hint': result}))


def catalog_controls(site, uri, db_env):
    # Exercise the same wheel helper as worker startup using an isolated, uncommitted schema.
    sys.path.insert(0, str(site))
    from alerta.database.backends.postgres.base import Backend
    definitions = {
        'none': (None, ()), 'global': (DDL['global'], ()),
        'status': (DDL['status'], ('status',)), 'severity': (DDL['severity'], ('severity',)),
        'reverse': ('(customer,status,last_receive_time,id)', ('status',)),
        'mixed_order': ('(customer,status,last_receive_time DESC,id ASC)', ()),
        'swapped': ('(status,customer,last_receive_time DESC,id DESC)', ()),
        'partial_open': (DDL['status'] + " WHERE status='open'", ()),
        'included': ('(customer,last_receive_time DESC,id DESC) INCLUDE (status)', ()),
        'expression': ('(customer,lower(status),last_receive_time DESC,id DESC)', ()),
        'opclass': ('(customer,status text_pattern_ops,last_receive_time DESC,id DESC)', ()),
        'collation': ('(customer,status COLLATE "C",last_receive_time DESC,id DESC)', ()),
        'legacy_customer': ('(customer,last_receive_time DESC,id DESC)', ()),
    }
    observed = {}
    with closing(psycopg2.connect(uri, **db_env)) as conn, conn.cursor() as cur:
        cur.execute('CREATE SCHEMA eligibility')
        cur.execute('SET LOCAL search_path=eligibility,pg_catalog')
        cur.execute('CREATE TABLE alerts (id text PRIMARY KEY, customer text, status text, severity text, last_receive_time timestamp)')
        for name, (definition, expected) in definitions.items():
            if definition:
                cur.execute('CREATE INDEX gate ON alerts '+definition)
            fields = [f for f in ('status', 'severity') if Backend._has_queue_ordering_index(conn, field=f)]
            assert fields == list(expected), (name, fields)
            assert Backend._has_customer_queue_index(conn) == (name in ('legacy_customer', 'included')), name
            observed[name] = fields
            if definition:
                cur.execute('DROP INDEX gate')
        # varchar can use text's default btree class through binary coercion.
        # The filtered optimization qualifies only the exact known comparison.
        cur.execute('ALTER TABLE alerts ALTER COLUMN status TYPE varchar')
        cur.execute('CREATE INDEX gate ON alerts '+DDL['status'])
        assert not Backend._has_queue_ordering_index(conn, field='status')
        observed['binary_compatible_other_input'] = []
    return observed


def truth(cur, customers, field, value, after=None, limit=21):
    # Field names come only from CASES; the visibility and seek conditions use bound values.
    binds = [customers, value, joint.CUTOFF]
    seek = ''
    if after is not None:
        seek = ' AND (last_receive_time,id)<(%s::timestamp,%s)'
        binds.extend(after)
    cur.execute(f'SELECT id, customer FROM alerts WHERE customer=ANY(%s) AND {field}=%s '
                f'AND last_receive_time<=%s::timestamp{seek} ORDER BY last_receive_time DESC,id DESC LIMIT %s',
                [*binds, limit])
    return list(cur)


def reads(port, tokens, cur, repetitions):
    records, content = {}, sha256()
    for role, customers in SCOPES.items():
        for field, value in CASES:
            expected = truth(cur, customers, field, value)
            params = {field: value, 'as-of': joint.CUTOFF, 'page-size': 10}
            for page in (0, 1):
                key = f'{role}/{value}/{page+1}'
                samples = []
                for _ in range(repetitions):
                    code, doc, ms = joint.get(port, tokens[role], params)
                    assert code == 200 and doc['more'] == (len(expected) > (page+1)*10)
                    assert [(a['id'],a['customer']) for a in doc['alerts']] == expected[page*10:(page+1)*10]
                    assert all(a[field] == value for a in doc['alerts'])
                    samples.append(round(ms, 3))
                    if len(samples) == 1:
                        content.update(json.dumps([key,doc['alerts'],doc['more']],sort_keys=True).encode())
                records[key] = samples
                if not doc['more']:
                    break
                params['cursor'] = doc['nextCursor']
    return records, content.hexdigest()


def mutation(port, tokens, cur, field, value):
    params = {field: value, 'as-of': joint.CUTOFF, 'page-size': 10}
    code, first, _ = joint.get(port, tokens['large'], params)
    assert code == 200 and first['more']
    last = first['alerts'][-1]
    seek = (last['lastReceiveTime'], last['id'])
    expected = truth(cur, ['large'], field, value, seek, 21)
    changed = [r[0] for r in expected[:4]]
    assert len(changed) == 4
    cur.execute('UPDATE alerts SET customer=%s WHERE id=%s', ('other', changed[0]))
    cur.execute(f'UPDATE alerts SET {field}=%s WHERE id=%s', ('closed' if field=='status' else 'major', changed[1]))
    cur.execute("UPDATE alerts SET last_receive_time=timestamp '2031-01-01' WHERE id=%s", (changed[2],))
    cur.execute('DELETE FROM alerts WHERE id=%s', (changed[3],))
    params['cursor'] = first['nextCursor']
    code, second, _ = joint.get(port, tokens['large'], params)
    expected = truth(cur, ['large'], field, value, seek, 11)
    assert code == 200 and len(expected)==11 and second['more']
    assert [(a['id'],a['customer']) for a in second['alerts']] == expected[:10]
    assert set(changed).isdisjoint(a['id'] for a in second['alerts'])
    assert joint.get(port, tokens['small'], params)[0] == 400
    assert joint.get(port, tokens['large'], dict(params, **{field:'changed'}))[0] == 400
    return {'modified': len(changed), 'current_rows_verified':10, 'cross_principal':400,'changed_filter':400}


def sender_writes(port, key, cur, pairs):
    parents, receipts, samples = {}, set(), {'generic': [], 'zabbix': []}
    cur.execute('CHECKPOINT')
    cur.execute('SELECT pg_current_wal_insert_lsn()')
    begin = cur.fetchone()[0]
    for i in range(pairs):
        # Each synthetic parent first arrives as major, then receives a duplicate;
        # updating last_receive_time makes this a real ordering-index maintenance workload.
        for name in samples:
            family = i // 2
            resource = 'cost-'+name+'-'+str(family)
            if name == 'generic':
                path = '/webhooks/generic/veeam'
                payload = {'alarm': 'Backup', 'state': 'Error', 'object': {'name': resource}}
            else:
                path = '/webhooks/zabbix'
                payload = {'host': resource, 'trigger_id': str(family+1), 'event_id': str(1000+i),
                           'event_value': 1, 'event_nseverity': 4}
            start = perf_counter()
            code, doc = request(port, key, 'POST', path, payload)
            samples[name].append(round(1000*(perf_counter()-start),3))
            a = doc.get('alert', {})
            assert code==201 and a['customer']=='east' and a['resource']==resource and a['duplicateCount']==i%2, (name,code)
            if i%2:
                assert parents[resource]==a['id']
            parents[resource]=a['id']
            assert a['lastReceiveId'] not in receipts
            receipts.add(a['lastReceiveId'])
    cur.execute('SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)::bigint', (begin,))
    wal = cur.fetchone()[0]
    cur.execute("SELECT resource,id,duplicate_count,last_receive_id FROM alerts WHERE customer='east'")
    state = list(cur)
    assert len(state)==pairs and len(receipts)==pairs*2
    assert all(parents[name]==ident and duplicate==1 and receipt in receipts for name,ident,duplicate,receipt in state)
    return {'http_ms': samples, 'parents':len(parents),'distinct_receipts':len(receipts),'physical_wal_bytes':wal}


def trial(args, lab, env, admin, cmd, sql, unused, harness):
    products = {arm: install(lab, sha) for arm,sha in (('control',CONTROL),('candidate',CANDIDATE))}
    db_env = {'user':env['PGUSER'],'password':env['PGPASSWORD']}
    checks = catalog_controls(products['candidate'][0], db_url('seed',lab), db_env)
    sql('seed', f"""UPDATE alerts SET customer=CASE WHEN n%10<6 THEN 'large' WHEN n%10=6 THEN 'small' ELSE 'other' END,
        status=CASE WHEN n<={args.rows//10} THEN 'ack' WHEN n%7<2 THEN 'open' ELSE 'closed' END,
        severity=CASE WHEN n%103=0 THEN 'critical' ELSE 'normal' END,
        last_receive_time=timestamp '2020-01-01'+(n/32)*interval '1 minute'
        FROM (SELECT id AS row_id,substring(resource FROM 6)::integer AS n FROM alerts) data
        WHERE id=row_id; ALTER TABLE alerts SET (autovacuum_enabled=false); VACUUM ANALYZE alerts;""")
    with (lab/'conf.py').open('a') as cfg:
        cfg.write(f"\nCUSTOMER_VIEWS=True\nOAUTH2_CLIENT_ID={joint.AUDIENCE!r}\nFASTPATH_INBOUND_PROFILES={PROFILE!r}\n"
                  "FASTPATH_FILTERED_QUEUE_FIELDS=os.environ.get('FIELDS','').split(',')\n")
    # This verifies the state on the actual serving process, not just a helper connection.
    entry = lab/'lab_app.py'
    entry.write_text(entry.read_text().replace('app = factory()', """app = factory()
    active = sorted(app.extensions.get('fastpath.filtered_queue_fields', ()))
    assert ','.join(active)==os.environ['EXPECTED_FIELDS'], (active,os.environ['EXPECTED_FIELDS'])"""))
    joint.SCOPES.update(SCOPES)
    tokens = {role:'Bearer '+joint.token(env, role) for role in SCOPES}
    sender = command([str(Path(sys.executable).parent/'alertad'),'key','--force','--username','bench@example.invalid',
                      '--scope','write:webhooks','--scope','read:alerts','--customer','east','--duration','10800'],
                     dict(env,DATABASE_URL=db_url('seed',lab),PYTHONPATH=str(products['candidate'][0])),lab)
    observations = []
    layouts = (LAYOUTS[0],LAYOUTS[-1]) if args.smoke else LAYOUTS
    for rep in range(1, 2 if args.smoke else 3):
        for layout in (layouts if rep==1 else reversed(layouts)):
            arms = ('control','candidate') if rep==1 else ('candidate','control')
            for arm in arms:
                cmd('createdb','-T','seed','sample')
                try:
                    for name in layout:
                        sql('sample',f'CREATE INDEX bench_{name} ON alerts {DDL[name]}')
                    sql('sample','ANALYZE alerts')
                    site = products[arm][0]
                    uri = db_url('sample',lab)
                    expected = sorted(set(layout) & {'status','severity'}) if arm=='candidate' else []
                    local = dict(env,DATABASE_URL=uri,GUNICORN_CMD_ARGS='--no-control-socket',
                                 FIELDS='status,severity',EXPECTED_FIELDS=','.join(expected))
                    inspected = json.loads(subprocess.check_output([sys.executable,'-I',__file__,'--inspect',site],
                                                env=local,cwd=lab,text=True,timeout=60))
                    assert inspected['admitted']==expected, (inspected,expected)
                    if arm=='candidate' and layout==LAYOUTS[-1]:
                        for configured, active in (('', []), ('status', ['status']), ('severity', ['severity'])):
                            env_subset=dict(local,FIELDS=configured)
                            subset=json.loads(subprocess.check_output([sys.executable,'-I',__file__,'--inspect',site],
                                               env=env_subset,cwd=lab,text=True,timeout=60))
                            assert subset['admitted']==active and all(
                                value == (key.split('/')[0]!='shared' and key.split('/')[1] in active)
                                for key,value in subset['hint'].items())

                    for role,customers in SCOPES.items():
                        for field in ('status','severity'):
                            assert inspected['hint'][role+'/'+field] == (len(customers)==1 and field in expected)
                    with closing(psycopg2.connect(uri,**db_env)) as conn, conn.cursor() as cur:
                        conn.autocommit = True
                        with lab_api(site,lab,local,admin,uri) as port:
                            samples, digest = reads(port,tokens,cur,2 if args.smoke else 8)
                            writes = sender_writes(port,sender,cur,12 if args.smoke else 80)
                            mutations = {field:mutation(port,tokens,cur,field,value)
                                         for field,value in (('status','open'),('severity','normal'))}
                        sizes={n:int(sql('sample',f"SELECT pg_relation_size('bench_{n}')")) for n in layout}
                    observations.append(dict(rep=rep,layout=layout,arm=arm,fields=inspected,
                                             index_bytes=sizes,reads=samples,senders=writes,mutation=mutations,digest=digest))
                    print('Qualified',rep,layout,arm,file=sys.stderr,flush=True)
                finally:
                    cmd('dropdb','sample')
    assert len({p['digest'] for p in observations})==1
    return {'rows':args.rows,'postgres':cmd('postgres','--version'),'harness':harness,
            'control':CONTROL,'candidate':CANDIDATE,'wheels':{k:v[1] for k,v in products.items()},
            'index_controls':checks,'phases':observations}


if __name__ == '__main__':
    if len(sys.argv)==3 and sys.argv[1]=='--inspect':
        inspect_wheel(Path(sys.argv[2]))
    else:
        ap=argparse.ArgumentParser(description=__doc__)
        ap.add_argument('--disposable-local',action='store_true',required=True)
        ap.add_argument('--smoke',action='store_true')
        args=ap.parse_args()
        if not __debug__:
            ap.error('Run with assertions enabled')
        args.rows=3000 if args.smoke else 100000
        with TemporaryDirectory(prefix='fp-admit-') as d:
            print(json.dumps(matrix(Path(d),args,experiment=lambda *a:trial(args,*a)),
                             separators=(',',':')))
