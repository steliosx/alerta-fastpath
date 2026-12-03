"""Compare alert-local queue ordering when a downstream rejects an older problem."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import sys
import tempfile
from threading import Event
import time

from concurrent_delivery import APP, ROOT, connect, drain, require, send
from delivery_sink import sink
from essential_receivers import PROFILE
from operator_shift import request, worker
from outbox_trial import claim
from pool_matrix import command, db_url, matrix


def claim_in_order(conn, tenant):
    with conn, conn.cursor() as cur:
        cur.execute("""
            WITH picked AS (
                SELECT q.delivery_id FROM outbox_lab.outbox q
                 WHERE q.tenant=%s AND NOT q.delivered AND q.due_at <= clock_timestamp()
                   AND NOT EXISTS (SELECT 1 FROM outbox_lab.outbox older
                                    WHERE older.tenant=q.tenant AND older.parent_id=q.parent_id
                                      AND older.ordinal < q.ordinal AND NOT older.delivered)
                 ORDER BY q.due_at, q.delivery_id LIMIT 1 FOR UPDATE OF q SKIP LOCKED
            )
            UPDATE outbox_lab.outbox o SET leased=true, attempt=attempt+1,
                   due_at=clock_timestamp()+interval '15 seconds'
            FROM picked WHERE o.tenant=%s AND o.delivery_id=picked.delivery_id
            RETURNING o.tenant,o.delivery_id,o.payload,o.attempt
        """, (tenant, tenant))
        return cur.fetchone()


def run_case(lab, env, key, cmd, sql, policy, clients, repetition):
    label = f'{policy}-{clients}-{repetition}'
    case = lab / label
    case.mkdir()
    cmd('createdb', '-T', 'seed', 'shift')
    try:
        east = command([str(Path(sys.executable).parent / 'alertad'), 'key', '--force', '--username',
                        'bench@example.invalid', '--scope', 'write:webhooks', '--scope', 'read:alerts',
                        '--customer', 'east', '--duration', '3600'],
                       dict(env, DATABASE_URL=db_url('shift', lab), PYTHONPATH=str(lab/'candidate')), lab)
        sql('shift', (ROOT / 'bench/sql/lab_delivery_queue.sql').read_text())
        sql('shift', """
            ALTER TABLE outbox_lab.outbox ADD COLUMN ordinal bigint GENERATED ALWAYS AS IDENTITY,
                ADD COLUMN parent_id text GENERATED ALWAYS AS (payload->>'id') STORED;
            CREATE INDEX parent_pending ON outbox_lab.outbox(tenant,parent_id,ordinal) WHERE NOT delivered;
        """)
        with sink(case, .025) as (target, ledger):
            config = f'CUSTOMER_VIEWS=True\nFASTPATH_INBOUND_PROFILES={PROFILE!r}\n'
            with worker(lab, env, lab/'candidate', key, label, config) as port:
                # Seed the outbox through the normal authenticated handler. Starting the drain
                # after the first HTTP reply lets us select its generated receipt for a controlled failure.
                first, _, _ = send(port, east, 'zabbix', 'order-probe', event_id=200)
                ledger.reject_receipt = first['lastReceiveId']
                begin = time.monotonic()
                ledger.reject_until = begin + .65
                stop = Event()
                picked = claim_in_order if policy == 'per-alert' else claim
                with ThreadPoolExecutor(max_workers=clients) as workers:
                    running = [workers.submit(drain, env, target, stop, picked) for _ in range(clients)]
                    try:
                        second, _, _ = send(port, east, 'zabbix', 'order-probe', event_id=201)
                        last, _, _ = send(port, east, 'zabbix', 'order-probe', recovery=True, event_id=202)
                        urgent, _, _ = send(port, east, 'generic', 'independent-alert')
                        deadline = begin + 15
                        with closing(connect(env)) as observer:
                            observer.autocommit = True
                            while time.monotonic() < deadline:
                                with observer.cursor() as cur:
                                    cur.execute('SELECT count(*) FROM outbox_lab.outbox WHERE NOT delivered')
                                    if cur.fetchone()[0] == 0:
                                        break
                                for future in running:
                                    if future.done():
                                        future.result()
                                        raise RuntimeError('Drainer stopped')
                                time.sleep(.025)
                            else:
                                raise RuntimeError('Timed out waiting for the two parents')
                    finally:
                        stop.set()
                    stats = [future.result() for future in running]
                expected = [first, second, last]
                require(len({v['id'] for v in expected}) == 1 and
                        [v['status'] for v in expected] == ['open','open','closed'],
                        'Synthetic lifecycle did not follow the expected transitions')
                events = sorted(ledger.snapshot(), key=lambda row: row[1])
                require(ledger.refusals > 0 and len(events) == 4 and all(n == 1 for _,_,n in events),
                        'Temporary refusal or four distinct receiver effects missing')
                require({a['lastReceiveId']: a for a,_,_ in events} ==
                        {a['lastReceiveId']: a for a in [*expected,urgent]}, 'Notification payloads changed')
                index = {p['lastReceiveId']: i for i,p in enumerate(expected,1)}
                ordered = [index[a['lastReceiveId']] for a,_,_ in events if a['id']==first['id']]
                if policy == 'per-alert':
                    require(ordered == [1, 2, 3], 'Parent delivery order changed')
                else:
                    require(ordered[-1] == 1, 'The delayed original did not overtake the recovery')
                effect_time = {a['lastReceiveId']: at for a,at,_ in events}
                require(effect_time[urgent['lastReceiveId']] < effect_time[first['lastReceiveId']],
                        'Blocked original delayed the unrelated parent until after its retry')
                code, current = request(port,east,'GET','/alert/'+first['id'])
                require(code == 200 and current['alert']['lastReceiveId']==last['lastReceiveId']
                        and current['alert']['status']=='closed', 'Source alert did not retain its recovery')
                return dict(policy=policy, workers=clients, repetition=repetition, effect_order=ordered,
                            source_status='closed', last_received_status=expected[ordered[-1]-1]['status'],
                            source_receipts=3, unique_effects=4, refusals=ledger.refusals,
                            urgent_effect_ms=round(1000*(effect_time[urgent['lastReceiveId']]-begin),2),
                            recovered_parent_all_effects_ms=round(1000*(max(effect_time.values())-begin),2),
                            drains=stats)
    finally:
        cmd('dropdb', 'shift')


def exercise(lab, env, key, cmd, sql, baseline, head):
    arms = [('any-due',1), ('per-alert',1), ('any-due',4), ('per-alert',4)]
    cases = [run_case(lab, env, key, cmd, sql, policy, workers, rep)
             for rep in range(2) for policy,workers in (arms if rep == 0 else reversed(arms))]
    return dict(harness=head, app=APP, postgres=cmd('postgres','--version'), cases=cases)


if __name__=='__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    args = parser.parse_args()
    args.rows = 1000
    with tempfile.TemporaryDirectory(prefix='fp-order-') as folder:
        print(json.dumps(matrix(Path(folder),args,experiment=exercise,baseline=APP)))
