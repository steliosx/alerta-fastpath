"""Bounded PG19 physical-standby visibility experiment on private Unix sockets."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

import psycopg2
from psycopg2.extras import PhysicalReplicationConnection

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'fastpath_tests'))
from test_pool_postgres import DATABASE, PORT, USER, PgLab


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


class Cleanup:
    def __init__(self, stack):
        self.addCleanup = stack.callback


def one(lab, site, sql, args=()):
    return lab.query(site, sql, args)[0][0]


def replay_pause(lab):
    one(lab, 'b', 'SELECT pg_wal_replay_pause()')
    end = time.monotonic() + 4
    while time.monotonic() < end:
        if one(lab, 'b', 'SELECT pg_get_wal_replay_pause_state()') == 'paused':
            return
        time.sleep(.01)
    raise RuntimeError('Standby failed to enter the paused replay state')


def identify(lab, site):
    with closing(psycopg2.connect(connection_factory=PhysicalReplicationConnection,
                                  host=str(lab.sockets[site]), port=PORT, user=USER)) as conn:
        with conn.cursor() as cur:
            cur.execute('IDENTIFY_SYSTEM')
            sysid, timeline, position, _ = cur.fetchone()
            return {'system': str(sysid), 'timeline': int(timeline), 'position': str(position)}


def history(lab, timeline):
    with closing(psycopg2.connect(connection_factory=PhysicalReplicationConnection,
                                  host=str(lab.sockets['b']), port=PORT, user=USER)) as conn:
        with conn.cursor() as cur:
            cur.execute(f'TIMELINE_HISTORY {int(timeline)}')
            _, data = cur.fetchone()
            data = bytes(data).decode() if not isinstance(data, str) else data
            return [line.split()[:2] for line in data.splitlines() if line and not line.startswith('#')]


def wait(cur, lsn, timeout_ms=600, mode='standby_replay'):
    cur.execute('WAIT FOR LSN %s WITH (MODE %s, TIMEOUT %s, NO_THROW)',
                (lsn, mode, f'{timeout_ms}ms'))
    return cur.fetchone()[0]


def snapshot(lab, site, ident, tenant):
    return lab.query(site, 'SELECT status FROM pool_test.alerts WHERE customer=%s AND id=%s', (tenant, ident))


def writer_fence(lab, site='a'):
    return one(lab, site, 'SELECT pg_current_wal_insert_lsn()')


def main():
    from alerta.fastpath import create_app
    from alerta.models.enums import Scope
    from alerta.models.key import ApiKey

    for name in tuple(os.environ):
        if name.startswith('PG'):
            del os.environ[name]
    with ExitStack() as stack:
        lab = PgLab(Cleanup(stack))
        version = one(lab, 'a', 'SHOW server_version')
        require(one(lab, 'a', 'SHOW server_version_num') == '190000', 'Requires exact PostgreSQL 19.0')
        app = create_app({'DATABASE_URL': lab.uri(), 'DATABASE_NAME': DATABASE, 'DATABASE_SCHEMA': 'pool_test',
                          'AUTH_REQUIRED': True, 'ALLOW_READONLY': False, 'CUSTOMER_VIEWS': True,
                          'AUDIT_URL': None, 'PLUGINS': [], 'SECRET_KEY': secrets.token_hex(32),
                          'DATABASE_RAISE_ON_ERROR': True, 'LOG_LEVEL': 'CRITICAL', 'FASTPATH_POOL_SIZE': 2})
        client = app.test_client()
        with app.test_request_context('/'):
            admin = ApiKey(user='fixture-admin', scopes=[Scope.admin]).create().key

        def http(method, route, key, expected, payload=None):
            resp = client.open(route, method=method, headers={'Authorization': 'Key '+key}, json=payload)
            require(resp.status_code == expected, f'{method} {route.split("/")[1]} expected {expected}, got {resp.status_code}')
            return resp.get_json(silent=True) or {}

        def make_key(customer):
            return http('POST','/key',admin,201,{'user':customer+'-fixture','customer':customer,
                        'scopes':['read:alerts','write:alerts']})['key']

        east, west = make_key('east'), make_key('west')
        revoked = make_key('east')
        def post(name, key=east):
            return http('POST','/alert',key,201,{'resource': name, 'event':'HighLoad', 'severity':'major',
                                                  'environment':'Production','service':['Compute']})['alert']['id']
        ident = post('visibility')
        post('visibility', west)
        lab.standby('a','b')
        lab.wait_replay('a','b')
        initial = identify(lab,'a')
        standby_identity = identify(lab,'b')
        require(initial['system'] == standby_identity['system'] and initial['timeline'] == standby_identity['timeline'],
                'Initial physical member identity or timeline differs')
        replay_pause(lab)
        http('PUT','/alert/'+ident+'/action',east,200,{'action':'ack','text':'visibility-fixture'})
        http('GET','/alert/'+ident,west,404)
        require(http('GET','/alert/'+ident,east,200)['alert']['status'] == 'ack','Writer did not acknowledge the action')
        fence = writer_fence(lab)
        with closing(lab.connect('b')) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                flushed = wait(cur, fence, 3000, 'standby_flush')
                started = time.monotonic()
                stopped = wait(cur, fence, 100)
                timeout_elapsed = round((time.monotonic()-started)*1000,2)
        old_status = snapshot(lab,'b',ident,'east')
        require(flushed == 'success' and stopped == 'timeout' and old_status == [('open',)],
                'Flush/replay distinction was not observed')
        one(lab,'b','SELECT pg_wal_replay_resume()')
        with closing(lab.connect('b')) as conn, conn.cursor() as cur:
            cur.execute('SET TRANSACTION READ ONLY')
            resumed = wait(cur,fence,3000)
            cur.execute('SELECT id, status FROM pool_test.alerts WHERE customer=%s AND id=%s',('east',ident))
            require(resumed=='success' and cur.fetchall()==[(ident,'ack')], 'Replay did not make ACK visible')
            cur.execute('SELECT id FROM pool_test.alerts WHERE customer=%s AND id=%s',('west',ident))
            require(cur.fetchall()==[], 'Scoped lookup returned the other tenant')
        replay_pause(lab)
        http('DELETE','/key/'+revoked,admin,200)
        http('GET','/alert/'+ident,revoked,401)
        with closing(lab.connect('b')) as conn, conn.cursor() as cur:
            old_wait=wait(cur,fence)
            cur.execute('SELECT count(*) FROM pool_test.keys WHERE key=%s AND customer=%s',(revoked,'east'))
            stale_key_count=cur.fetchone()[0]
        require(old_wait=='success' and stale_key_count==1,'A fresh revocation did not expose a stale successful fence')
        one(lab,'b','SELECT pg_wal_replay_resume()')
        lab.wait_replay('a','b')
        require(one(lab,'b','SELECT count(*) FROM pool_test.keys WHERE key=%s',(revoked,))==0,'Revoked key did not converge')

        # Coordinate controlled replay delays on a separate admin connection.
        # Round trips count only position/wait requests on a single ready session.
        samples = []
        for rep in range(12):
            for delay in (0, 35, 95):
                for variant in (('native','client') if rep % 2 == 0 else ('client','native')):
                    if delay:
                        replay_pause(lab)
                    marker=post(f'timing-{rep}-{delay}-{variant}')
                    token=writer_fence(lab)
                    if not delay:
                        lab.wait_replay('a','b')
                    with closing(lab.connect('b')) as conn, ThreadPoolExecutor(max_workers=1) as workers:
                        conn.autocommit=True
                        def release():
                            time.sleep(delay/1000)
                            one(lab,'b','SELECT pg_wal_replay_resume()')
                        with conn.cursor() as cur:
                            start=time.monotonic()
                            future=workers.submit(release) if delay else None
                            commands=1
                            if variant=='native':
                                require(wait(cur,token,1500)=='success','Wait did not release')
                            else:
                                while True:
                                    cur.execute('SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn',(token,))
                                    if cur.fetchone()[0]:
                                        break
                                    require(time.monotonic()-start < 1.5,'Bounded client check expired')
                                    time.sleep(.020)
                                    commands+=1
                            elapsed=(time.monotonic()-start)*1000
                            if future:
                                future.result(timeout=2)
                            cur.execute('SELECT status FROM pool_test.alerts WHERE customer=%s AND id=%s',('east',marker))
                            require(cur.fetchall()==[('open',)],'The actual alert was missing in a timing arm')
                        samples.append(dict(rep=rep, delay_ms=delay, method=variant, elapsed_ms=round(elapsed,3),
                                            position_round_trips=commands))
        # A position sampled before COMMIT is another way to release too early.
        with closing(lab.connect('a')) as writer:
            with writer.cursor() as cur:
                cur.execute('CREATE TABLE pool_test.precommit_probe (id integer)')
                writer.commit()
                cur.execute('INSERT INTO pool_test.precommit_probe VALUES (42)')
                cur.execute('SELECT pg_current_wal_insert_lsn()')
                premature = cur.fetchone()[0]
                post('precommit-flush-control')
                with closing(lab.connect('b')) as reader, reader.cursor() as check:
                    premature_wait = wait(check,premature,3000)
                    check.execute('SELECT count(*) FROM pool_test.precommit_probe')
                    require(premature_wait=='success' and check.fetchone()[0]==0, 'Premature fence became visible')
                writer.rollback()
        # Stop B before the write; A is fenced before promotion so no dual writers exist.
        lab.wait_replay('a','b')
        lab.stop('b')
        lost = post('unreplicated')
        lost_fence = writer_fence(lab)
        require(http('GET','/alert/'+lost,east,200)['alert']['id']==lost,'Writer receipt missing before fencing')
        lab.stop('a')
        lab.start('b', lab.root/'b-from-a')
        require(snapshot(lab,'b',lost,'east')==[], 'Disconnected standby nevertheless received the old write')
        lab.promote('b')
        promoted = identify(lab,'b')
        ancestry = history(lab,promoted['timeline'])
        fork = next(pos for tli,pos in ancestry if int(tli)==initial['timeline'])
        require(initial['system']==promoted['system'] and initial['timeline']!=promoted['timeline']
                and one(lab,'b','SELECT %s::pg_lsn < %s::pg_lsn',(fork,lost_fence)), 'Branch point was not before old receipt')
        with closing(lab.connect('b')) as conn, conn.cursor() as cur:
            require(wait(cur,lost_fence)=='not in recovery','Expected promotion guard on new primary')
        # A fresh physical copy (separate data directory) follows B's new lineage.
        lab.standby('b','a')
        fresh = post('surviving-writer-control')
        fresh_position=writer_fence(lab,'b')
        # Generate a later committed record. In a quiescent cluster an insert
        # pointer after segment padding can otherwise stay beyond the replay LSN.
        post('flush-control-for-fresh-fence')
        require(one(lab,'b','SELECT %s::pg_lsn >= %s::pg_lsn',(fresh_position,lost_fence)), 'New lineage did not cross the old LSN')
        with closing(lab.connect('a')) as conn, conn.cursor() as cur:
            wrong_lineage = wait(cur,lost_fence,3000)
            require(wait(cur,fresh_position,3000)=='success','New standby did not catch new primary')
            cur.execute('SELECT id FROM pool_test.alerts WHERE customer=%s AND id IN (%s,%s)',('east',lost,fresh))
            require(wrong_lineage=='success' and cur.fetchall()==[(fresh,)], 'Numeric fence failed to discriminate the divergent branch')
        rejoined = identify(lab,'a')
        require(one(lab,'a','SELECT pg_is_in_recovery()') and rejoined['system']==promoted['system']
                and rejoined['timeline']==promoted['timeline'], 'Reseeded member does not report the new writer lineage')
        return {'app_tree':subprocess.check_output(['git','-C',ROOT,'rev-parse','HEAD:alerta'],text=True).strip(),
                'driver':subprocess.check_output(['git','-C',ROOT,'rev-parse','HEAD'],text=True).strip(),
                'postgres':version,'controlled_delay_samples':samples,
                'ack_replay':{'standby_flush':flushed,'paused_wait':stopped,'timeout_ms_observed':timeout_elapsed,
                              'visible_while_paused':old_status[0][0],'replayed_wait':resumed,'visible_after':'ack',
                              'foreign_rows':0},
                'before_commit':{'standby_wait':premature_wait,'visible_rows':0,'writer_rolled_back':True},
                'revoked_key':{'old_fence':old_wait,'writer_http':401,'stale_key_rows':1,'caught_up_key_rows':0},
                'divergence':{'before_timeline':initial['timeline'],'after_timeline':promoted['timeline'],
                              'same_system_identifier':True,'rejoined_timeline':rejoined['timeline'],
                              'rejoined_in_recovery':True,'fork_lsn':fork,'old_acknowledged_fence':lost_fence,
                              'new_writer_fence':fresh_position,'standby_on_new_timeline_for_old_token':wrong_lineage,
                              'old_alert_present':False,'new_control_present':True,'primary_wait':'not in recovery'}}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.parse_args()
    print(json.dumps(main()))
