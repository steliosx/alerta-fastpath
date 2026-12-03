"""Qualify installed application and site wheels over Gunicorn and private PostgreSQL."""

import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
from http.client import HTTPConnection
from importlib import metadata
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode
import uuid

import psycopg2


WEST = 'west@example.invalid'
EAST = 'east@example.invalid'
PLUGINS = ['site_enrich', 'site_check']
LABELS = ['enrich', 'check']
PGPORT = 18353


def require(value, reason):
    if not value:
        raise RuntimeError(reason)


def run(args, cwd, env):
    return subprocess.run(args, cwd=cwd, env=env, check=True, capture_output=True, text=True, timeout=75).stdout.strip()


def sql(url, query, args=()):
    with psycopg2.connect(url) as conn, conn.cursor() as cur:
        cur.execute(query, args)
        return cur.fetchall() if cur.description else []


def ledger(url, ident):
    row = sql(url, 'SELECT customer,status,duplicate_count,last_receive_id,tags,attributes FROM alerts WHERE id=%s',
              (ident,))[0]
    hist = sql(url, 'SELECT h.type,h.status,h.text,h."user" FROM alerts a,unnest(a.history) '
               'WITH ORDINALITY h WHERE a.id=%s ORDER BY h.ordinality', (ident,))
    return dict(customer=row[0], status=row[1], duplicates=row[2], receipt=row[3],
                tags=sorted(row[4]), attributes=row[5], history=[list(r) for r in hist])


def nonce():
    return f'v2.{int(time.time())}.{uuid.uuid4()}'


def ident(label):
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, 'site-hooks.synthetic.invalid/' + label))


def request(port, method, path, step, *, key=None, body=None, intent=None):
    conn = HTTPConnection('127.0.0.1', port, timeout=10)
    headers = {'Content-Type': 'application/json', 'X-Trial-Step': step}
    if key:
        headers['Authorization'] = 'Key ' + key
    if intent:
        headers['Idempotency-Key'] = intent
    try:
        conn.request(method, path, headers=headers, body=json.dumps(body) if body is not None else None)
        response = conn.getresponse()
        raw = response.read()
        return response.status, json.loads(raw) if raw and 'json' in response.headers.get('Content-Type', '') else {}
    finally:
        conn.close()


@contextmanager
def serve(lab, env):
    with socket.socket() as sock, (lab / 'private-worker.log').open('ab') as log:
        sock.bind(('127.0.0.1', 0))
        sock.listen(16)
        port = sock.getsockname()[1]
        cmd = [str(Path(sys.executable).with_name('gunicorn')), '--workers', '1', '--threads', '2',
               '--bind', f'fd://{sock.fileno()}', 'synthetic_site:application()']
        worker = subprocess.Popen(cmd, cwd=lab, env=env, stdout=log, stderr=log, pass_fds=(sock.fileno(),))
        try:
            end = time.monotonic() + 25
            while time.monotonic() < end:
                require(worker.poll() is None, 'Gunicorn exited during startup')
                try:
                    if request(port, 'GET', '/management/gtg', 'readiness')[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(.1)
            else:
                raise RuntimeError('Gunicorn readiness deadline')
            yield port
        finally:
            if worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(10)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.wait(5)


def traces(path):
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def settings(lab, plugins, audit, skip):
    (lab/'conf.py').write_text(f"""
AUTH_REQUIRED = True
ALLOW_READONLY = False
DATABASE_RAISE_ON_ERROR = True
DEBUG = False
CUSTOMER_VIEWS = True
SIGNUP_ENABLED = False
ADMIN_USERS = {list((WEST, EAST))!r}
ALLOWED_ENVIRONMENTS = ['Production']
PLUGINS = {plugins!r}
PLUGINS_RAISE_ON_ERROR = True
AUDIT_TRAIL = []
SITE_LABEL = 'night-desk'
SITE_AUDIT = {audit!r}
FASTPATH_OPERATOR_CONSOLE = True
FASTPATH_OPERATOR_REPLAY_ACK = True
FASTPATH_SKIP_UNCHANGED_ACTION_METADATA = {skip!r}
FASTPATH_POOL_SIZE = 2
""")
    # Distinct mtime for file-based configuration is unnecessary; each WSGI process starts fresh.


def check_trace(records, step, stages, event, actor, tenant, ident_, committed_status):
    selected = [r for r in records if r['step'] == step]
    hooks = [(r['stage'], r['plugin']) for r in selected if r['kind'] == 'hook']
    require(hooks == [(stage, label) for stage in stages for label in LABELS], f'{step} hook order: {hooks!r}')
    require(all(r['customer'] == tenant for r in selected if r['kind'] == 'hook'), f'{step} hook tenant')
    audits = [r for r in selected if r['kind'] == 'write_audit']
    require(len(audits) == 1 and selected[-1] == audits[0], f'{step} expected one final write-audit')
    audit = audits[0]
    require((audit['event'], audit['user'], audit['customers'], audit['id'], audit['committed']) ==
            (event, actor, [tenant], ident_, [tenant, committed_status]), f'{step} audit: {audit!r}')


def exercise(lab, env, candidate):
    url = env['DATABASE_URL']
    log = Path(env['SITE_TRACE'])
    configs = [(PLUGINS, True, candidate)]
    keys = {}
    for tenant, who in (('west', WEST), ('east', EAST)):
        keys[tenant] = run([str(Path(sys.executable).with_name('alertad')), 'key', '--force', '--username', who,
                            '--scope', 'read:alerts', '--scope', 'write:alerts', '--customer', tenant,
                            '--duration', '3600'], lab, env)
        require(len(keys[tenant]) == 40, 'incorrect scoped key bootstrap')
    west, east = keys['west'], keys['east']
    west_id, east_id = ident('west'), ident('east')
    statuses = {}

    def call(port, method, path, step, code, **kwargs):
        got, obj = request(port, method, path, step, **kwargs)
        require(got == code, f'{step} expected HTTP {code} got {got}, {obj.get("message")!r}')
        statuses[step] = got
        return obj

    def packet(receipt):
        return dict(id=receipt, resource='same-resource', event='SameEvent', environment='Production',
                    origin='synthetic-site', service=['Desk'], severity='major', tags=['desk'],
                    attributes={'initial': 'yes'}, text='sender')

    with serve(lab, env) as port:
        call(port, 'GET', '/alerts', 'anonymous', 401)
        for tenant, key, target in [('west', west, west_id), ('east', east, east_id)]:
            reply = call(port, 'POST', '/alert', 'create_' + tenant, 201, key=key, body=packet(target))['alert']
            require(reply['id'] == target and reply['customer'] == tenant, 'scoped create')
        other_before = ledger(url, east_id)
        for i in range(3):
            step = f'duplicate_{i+1}'
            receipt = ident(step)
            reply = call(port, 'POST', '/alert', step, 201, key=west, body=packet(receipt))['alert']
            row = ledger(url, west_id)
            require(reply['id'] == west_id and reply['duplicateCount'] == row['duplicates'] == i+1
                    and reply['lastReceiveId'] == row['receipt'] == receipt, step+' receipt')
            require(row['attributes'].get('siteReceipt') == receipt and row['attributes'].get('siteGroup') == 'night-desk'
                    and row['attributes'].get('siteStage') == 'check/post_receive', step+' plugin persistence')
        before = ledger(url, west_id)
        call(port, 'GET', '/alert/' + west_id, 'foreign_read', 404, key=east)
        call(port, 'PUT', '/alert/' + west_id + '/action', 'foreign_action', 404, key=east, body={'action':'ack'})
        call(port, 'PUT', '/alert/' + west_id + '/status', 'foreign_status', 404, key=east, body={'status':'closed'})
        if candidate:
            obj = call(port, 'PUT', '/operator/alerts/' + west_id + '/ack', 'protected_refusal', 409,
                       key=west, body={'action':'ack'}, intent=nonce())
            require('external hooks' in obj['message'], 'protected ACK must name its compatibility boundary')
            call(port, 'PUT', '/operator/alerts/' + west_id + '/ack', 'protected_foreign', 404,
                 key=east, body={'action':'ack'}, intent=nonce())
        require(ledger(url, west_id) == before, 'rejected access or protected intent mutated target')
        call(port, 'PUT', '/alert/'+west_id+'/action', 'action', 200, key=west, body={'action':'ack', 'text':'desk'})
        after_ack = ledger(url, west_id)
        ack_http = call(port, 'GET', '/alert/'+west_id, 'read_ack', 200, key=west)['alert']
        require(after_ack['status'] == ack_http['status'] == 'ack' and ack_http['attributes'] == after_ack['attributes']
                and after_ack['attributes']['siteStage'] == 'check/post_action', 'committed custom ACK readback')
        require([r for r in after_ack['history'] if r[0]=='ack'] == [
            ['ack','ack','desk/enrich/check/enrich/check',WEST]], f'ACK history: {after_ack["history"]!r}')
        call(port, 'PUT', '/alert/'+west_id+'/status', 'set_status', 200, key=west,
             body={'status':'closed', 'text':'shift-end'})
        final = ledger(url, west_id)
        fetched = call(port, 'GET', '/alert/'+west_id, 'read_closed', 200, key=west)['alert']
        require(fetched['status'] == final['status'] == 'closed' and fetched['attributes'] == final['attributes']
                and final['attributes']['siteStage'] == 'check/status_change', 'post-status readback')
        require([r for r in final['history'] if r[1]=='closed'] == [
            ['status','closed','shift-end/enrich/check',WEST]], f'status history: {final["history"]!r}')
        require(other_before == ledger(url,east_id), 'other tenant alert changed')
    records = traces(log)
    for tenant, who, target in [('west', WEST, west_id), ('east', EAST, east_id)]:
        check_trace(records, 'create_'+tenant, ['pre_receive','post_receive'], 'alert-received', who,tenant,target,'open')
    for i in range(3):
        check_trace(records, f'duplicate_{i+1}', ['pre_receive','post_receive'], 'alert-received', WEST,'west',west_id,'open')
    check_trace(records, 'action', ['take_action','status_change','post_action'], 'alert-actioned', WEST,'west',west_id,'ack')
    check_trace(records, 'set_status', ['status_change'], 'alert-status-changed', WEST,'west',west_id,'closed')
    require([r['stored_status'] for r in records if r['kind']=='post_action_observer'] == ['ack'], 'post-action commit visibility')
    blocked = {'anonymous','foreign_read','foreign_action','foreign_status','protected_refusal','protected_foreign',
               'read_ack','read_closed','readiness'}
    require(not any(r['step'] in blocked for r in records), 'a read or rejected request invoked a write hook')
    if candidate:
        guards = [r for r in records if r['kind']=='metadata_guard']
        require(len(guards)==1 and guards[0]['custom_snapshot'] is False and guards[0]['tag_count']==1
                and not guards[0]['null_attributes'], 'opt-in metadata check must select normal plugin persistence')
    probes = []
    if candidate:
        for mode, plugins, audit, code in [('custom-only',PLUGINS,False,409),('audit-only',[],True,409),
                                          ('built-in',[],False,200)]:
            settings(lab,plugins,audit,True)
            prior = ledger(url,east_id)
            with serve(lab,env) as port:
                intent = nonce()
                for verb in ('first','repeat'):
                    reply = call(port,'PUT','/operator/alerts/'+east_id+'/ack',mode+'-'+verb,code,
                                 key=east,body={'action':'ack','text':'guard-control'},intent=intent)
                    if code == 200:
                        require(reply['actionState']=='completed', 'built-in replay receipt')
            state = ledger(url,east_id)
            if code == 409:
                require(state == prior, mode+' refusal changed the target')
            else:
                require([r for r in state['history'] if r[0]=='ack']==[['ack','ack','guard-control',EAST]],
                        'built-in repeated ACK must commit once')
            probes.append({'mode':mode,'first_and_replay_http':code,'records_changed':state!=prior})
        require(sql(url,'SELECT count(*) FROM fastpath_ack_receipts') == [(1,)], 'unexpected receipt count')
    return dict(http=statuses, account_trace=records, west_after_ack=after_ack,west_after_status=final,
                untouched_east=other_before, guard_controls=probes)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--wheel',type=Path,required=True)
    p.add_argument('--plugin-wheel',type=Path,required=True)
    p.add_argument('--source',required=True)
    p.add_argument('--arm',choices=['control','candidate'],required=True)
    p.add_argument('--disposable-local',action='store_true',required=True)
    args=p.parse_args()
    import alerta
    import synthetic_site
    site=Path(sys.prefix).resolve()
    for module in (alerta,synthetic_site):
        require(Path(module.__file__).resolve().is_relative_to(site),'module shadowed outside installed environment')
    dist=metadata.distribution('alerta-fastpath')
    hooks=metadata.distribution('synthetic-fastpath-site-hooks')
    require(sorted(ep.name for ep in hooks.entry_points if ep.group=='alerta.plugins')==sorted(PLUGINS),
            'entry points missing')
    def artifact(path,package):
        digest=hashlib.sha256(path.read_bytes()).hexdigest()
        provenance=json.loads(package.read_text('direct_url.json'))
        require(provenance['archive_info']['hashes']['sha256']==digest,'installed wheel digest differs')
        return {'name':path.name,'sha256':digest}
    wheels=[artifact(args.wheel,dist),artifact(args.plugin_wheel,hooks)]
    with tempfile.TemporaryDirectory(prefix='fphooks-',dir='/tmp') as temp:
        lab=Path(temp)
        env=dict(os.environ, PGHOST=str(lab),PGPORT=str(PGPORT),PGUSER='lab',PGDATABASE='site',
                 DATABASE_URL='postgresql:///site?'+urlencode({'host':str(lab),'port':PGPORT,'user':'lab'}),
                 SECRET_KEY=secrets.token_hex(32),ALERTA_SVR_CONF_FILE=str(lab/'conf.py'),
                 SITE_TRACE=str(lab/'site.jsonl'))
        env.pop('PYTHONPATH',None)
        run(['initdb','--no-locale','-E','UTF8','-U','lab','--auth-local=trust','--auth-host=reject','-D','pg'],lab,env)
        run(['pg_ctl','-D','pg','-l','postgres.log','-w','start','-o',f"-h '' -p {PGPORT} -k {lab}"],lab,env)
        try:
            run(['createdb','site'],lab,env)
            settings(lab,PLUGINS,True,args.arm=='candidate')
            data=exercise(lab,env,args.arm=='candidate')
            pg=sql(env['DATABASE_URL'],'SHOW server_version')[0][0]
        finally:
            run(['pg_ctl','-D','pg','-m','fast','-w','stop'],lab,env)
    print(json.dumps(dict(arm=args.arm,source=args.source,wheels=wheels,python=sys.version.split()[0],postgres=pg,
                          gunicorn=metadata.version('gunicorn'),result=data),indent=2))


if __name__=='__main__':
    main()
