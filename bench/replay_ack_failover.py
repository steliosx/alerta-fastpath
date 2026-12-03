"""Recover three real desk ACK intents on a fenced asynchronous PostgreSQL timeline."""
from contextlib import closing
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

import psycopg2

from ha_capacity import check_tenant, elapsed, wait_pair, wait_replay
from ha_site_loss import (LossTopology, dcs_witness, fence, fingerprint, gap_bytes, main,
                          private_postmaster, promoted_timeline, require, wal)
from ha_topology import HOST, USER, http, until
from pool_matrix import row_id

APP = 'b8bd741adaecc9a5a2874ee0d7c83933a8f73173'


class ProtectedSite(LossTopology):
    extra_app_config = 'PLUGINS = []\nFASTPATH_OPERATOR_CONSOLE = True\nFASTPATH_OPERATOR_REPLAY_ACK = True\n'

    def __init__(self, directory, args):
        super().__init__(directory, args)
        self.application_source = Path(os.environ['FASTPATH_LAB_PRODUCT']).resolve()
        git = ['git', '-C', str(self.application_source)]
        require(subprocess.check_output(git + ['rev-parse', 'HEAD'], text=True).strip() == APP
                and not subprocess.check_output(git + ['status', '--porcelain', '--', 'alerta']),
                'Use the clean, pinned integration application checkout')


def send(lab, ingress, key, item, *, text=None):
    ident, nonce = item
    port = lab.ports[ingress, 'desk']
    with closing(HTTPConnection(HOST, port, timeout=9)) as client:
        started = time.monotonic()
        headers = {'Authorization': 'Key ' + key, 'Content-Type': 'application/json', 'Idempotency-Key': nonce}
        body = {'action': 'ack', 'text': text if text is not None else 'desk-' + ident}
        client.request('PUT', '/operator/alerts/' + ident + '/ack', json.dumps(body), headers)
        reply = client.getresponse()
        status, app = reply.status, reply.getheader('X-Fastpath-App')
        result = json.loads(reply.read())
        return {'http': status, 'state': result.get('actionState'), 'app': app,
                'errors': result.get('errors'), 'latency_ms': elapsed(started)}


def snapshot(lab, site, items):
    out = {}
    for kind, (ident, nonce) in items.items():
        key = sha256(json.dumps(['ack-v2', ['login', USER], ident, nonce], separators=(',', ':')).encode()).digest()
        row, = lab.sql(site, """SELECT status,customer,cardinality(history),
            (SELECT count(*) FROM unnest(history) h WHERE h.id=a.id AND h.type='ack'
              AND h.status='ack' AND h.text='desk-'||a.id AND h."user"=%s),
            (SELECT outcome FROM fastpath_ack_receipts WHERE key=%s)
            FROM alerts a WHERE id=%s""", (USER, key, ident))
        require(row[1]=='west', 'Wrong customer in database snapshot')
        out[kind] = dict(status=row[0], history_entries=row[2], matching_acks=row[3], receipt=row[4])
    return out


def get(lab, ingress, key, item):
    ident, _ = item
    status, body, app = http(lab.ports[ingress, 'desk'], 'GET', '/alert/'+ident, auth='Key '+key)
    row = (body or {}).get('alert', {})
    return status, row.get('status'), row.get('id'), row.get('customer'), app


def check_state(state, status, receipt):
    acked = int(status=='ack')
    require(state==dict(status=status, history_entries=1+acked, matching_acks=acked, receipt=receipt),
            f'Unexpected history or receipt: {state}')


def qualified(lab, stack, report):
    report['app'] = APP
    report['calibration_ms'] = lab.start_cluster(stack)
    key = lab.start_apps(stack, lab.args.arm, 1000)
    timeline = wait_pair(lab, 'a')
    east = row_id(1000)
    check_tenant(lab, key, east, 'a')
    names = ('retained', 'pending', 'lost')
    items = {name:(row_id(i),f'v2.{int(time.time())}.{uuid4()}') for i,name in enumerate(names, 1)}
    received = {}
    retained = received['retained'] = send(lab, 'b', key, items['retained'])
    require((retained['http'], retained['state'])==(200, 'completed'), 'Replicated ACK did not complete')

    # Holding only the target alert leaves receipt admission free to commit.
    with closing(psycopg2.connect(host=HOST, port=lab.ports['a','pg'], dbname='fastpath',
                                  user='postgres', password=lab.secret['pg'], connect_timeout=2)) as blocker:
        with blocker.cursor() as cur:
            cur.execute('SELECT id FROM alerts WHERE id=%s FOR UPDATE', (items['pending'][0],))
            require(cur.fetchone()==(items['pending'][0],), 'Lock target missing')
        pending = received['pending'] = send(lab, 'a', key, items['pending'])
        require((pending['http'], pending['state'])==(503,'busy'), 'Expected a recorded, unfinished intent')
        blocker.rollback()
    report['healthy_replay_fence'] = wait_replay(lab, 'a')
    before = snapshot(lab,'b',items)
    require(before==snapshot(lab,'a',items), 'Healthy members disagree')
    check_state(before['retained'],'ack','completed')
    check_state(before['pending'],'open','pending')
    check_state(before['lost'],'open',None)
    original = fingerprint(lab, 'a', east)
    require(fingerprint(lab,'b',east)==original,'Foreign control did not replicate')
    fd = stack.enter_context(private_postmaster(lab))
    lab.wal_stacks['a'].close()
    until(lambda: wal(lab)['senders_to_b']==0 and
          lab.sql('b',"SELECT count(*) FROM pg_stat_wal_receiver WHERE status='streaming'")==[(0,)],
          'both ends of the WAL stream stopped', 10, lab.procs)
    at_cut = wal(lab)
    lost = received['lost'] = send(lab, 'b', key, items['lost'])
    require((lost['http'],lost['state'])==(200,'completed'),'Gap ACK did not complete')
    check = get(lab,'b',key,items['lost'])
    require(check[:4]==(200,'ack',items['lost'][0],'west') and check[4].startswith('a-'),
            'Original action was not returned and read back from A')
    old = snapshot(lab,'a',items)
    check_state(old['lost'],'ack','completed')
    require(snapshot(lab,'b',items)==before, 'Disconnected standby observed changes')
    report.update(before_gap_on_both=before, old_writer_before_loss=old, original_http=received,
                  gap_bytes=gap_bytes(at_cut,wal(lab)))
    zero = time.monotonic()
    report['fencing'] = fence(lab,fd,zero)
    until(lambda:lab.role('b','primary'), 'automatic promotion',55,lab.procs)
    report['timelines']=[timeline,until(lambda:promoted_timeline(lab,timeline),'advanced SQL timeline',10,lab.procs)]
    report['quorum']=until(lambda:dcs_witness(lab),'survivor and third-site witness agree',8,lab.procs)
    require(snapshot(lab,'b',items)==before,'Surviving timeline has unexpected pre-retry state')
    def routes():
        views=[get(lab,site,key,items['lost']) for site in ('a','b')]
        return all(v[:4]==(200,'open',items['lost'][0],'west') and v[4] and v[4].startswith('b-') for v in views)
    until(routes, 'both desks reading the open alert on B',20,lab.procs)
    report['verified_routing_after_loss_ms']=elapsed(zero)
    conflict=send(lab,'a',key,items['retained'],text='different')
    require(conflict['http']==409 and 'ack_intent_conflict' in (conflict['errors'] or []),
            'Changed payload accepted for a surviving intent')
    report['retained_conflict']=conflict
    report['same_intent_retries']={}
    for name,item in items.items():
        attempts=[send(lab,site,key,item) for site in ('a','b')]
        require(all(x['http']==200 and x['state']=='completed' and x['app'].startswith('b-') for x in attempts),
                'Same intent retry failed on promoted B')
        check=get(lab,'b',key,item)
        require(check[:4]==(200,'ack',item[0],'west') and check[4].startswith('b-'),'Wrong scoped readback')
        report['same_intent_retries'][name]=attempts
    report['survivor_after_retries']=snapshot(lab,'b',items)
    for observed in report['survivor_after_retries'].values():
        check_state(observed,'ack','completed')
    check_tenant(lab,key,east,'b')
    require(fingerprint(lab,'b',east)==original,'Foreign control changed')
    report['foreign_row_unchanged']=True


if __name__=='__main__':
    raise SystemExit(main(experiment=qualified,topology=ProtectedSite,success='VERIFIED_ON_PROMOTED_TIMELINE'))
