"""Time application admission and verified HTTPS delivery while the outbox drains."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import math
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Event
import time

import psycopg2
import requests

from delivery_sink import sink
from essential_receivers import PROFILE
from operator_shift import request, worker
from pool_matrix import command, db_url, matrix
from outbox_trial import claim, finish

ROOT = Path(__file__).resolve().parents[1]
APP = 'b8bd741adaecc9a5a2874ee0d7c83933a8f73173'


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def quantiles(values):
    values = sorted(values)
    return {'n': len(values), **{
        key: round(values[math.ceil(frac * len(values)) - 1], 3)
        for key, frac in [('p50', .50), ('p95', .95), ('p99', .99)]
    }} if values else {'n': 0}


def connect(env):
    return psycopg2.connect(host=env['PGHOST'], port=env['PGPORT'], user=env['PGUSER'],
                            password=env['PGPASSWORD'], dbname='shift', connect_timeout=3)


def drain(env, target, stop, claim_job=claim):
    with closing(connect(env)) as conn, requests.Session() as client:
        client.trust_env = False
        retries = sent = 0
        while not stop.is_set():
            job = claim_job(conn, 'east')
            if job is None:
                stop.wait(.025)
                continue
            try:
                with client.post(target['url'], headers={'Authorization': 'Bearer ' + target['bearer']},
                                 json=job[2], verify=target['ca_bundle'], allow_redirects=False,
                                 timeout=(1, 2)) as res:
                    good = res.status_code == 204
            except requests.RequestException:
                good = False
            require(finish(conn, job, retry=not good), 'A worker failed to acknowledge its current lease')
            sent += good
            retries += not good
        return {'confirmed': sent, 'rescheduled': retries}


def send(port, key, kind, resource, *, recovery=False, event_id=7):
    if kind == 'generic':
        route = '/webhooks/generic/veeam'
        payload = {'object': {'name': resource}, 'alarm': 'Backup', 'state': 'OK' if recovery else 'Error'}
    else:
        route = '/webhooks/zabbix'
        payload = {'host': resource, 'trigger_id': '7', 'event_id': str(event_id),
                   'event_value': int(not recovery), 'event_nseverity': 5}
    started = time.monotonic()
    code, reply = request(port, key, 'POST', route, payload)
    ended = time.monotonic()
    require(code == 201 and reply['id'] == reply['alert']['id'], 'Receiver admission failed')
    a = reply['alert']
    fields = ('customer', 'id', 'lastReceiveId', 'event', 'resource', 'severity', 'status', 'duplicateCount')
    return {k: a[k] for k in fields}, started, ended


def trial(options, lab, env, key, cmd, sql, mode, fault, repetition):
    label = f'{mode}-{fault}-{repetition}'
    case = lab / label
    case.mkdir()
    cmd('createdb', '-T', 'seed', 'shift')
    try:
        keys = {t: command([str(Path(sys.executable).parent / 'alertad'), 'key', '--force', '--username',
                            'bench@example.invalid', '--scope', 'write:webhooks', '--scope', 'read:alerts',
                            '--customer', t, '--duration', '3600'],
                           dict(env, DATABASE_URL=db_url('shift', lab), PYTHONPATH=str(lab/'candidate')), lab)
                for t in ('east', 'west')}
        durable = mode != 'inline'
        drains = {'inline': 0, 'outbox1': 1, 'outbox4': 4}[mode]
        if durable:
            sql('shift', (ROOT / 'bench/sql/lab_delivery_queue.sql').read_text())
        with sink(case, .055) as (target, ledger):
            cfg = f'CUSTOMER_VIEWS=True\nFASTPATH_INBOUND_PROFILES={PROFILE!r}\n'
            if not durable:
                cfg += f'FASTPATH_OUTBOUND_TARGETS = {dict(east=target)!r}\n'
            with worker(lab, env, lab/'candidate', key, label, cfg) as port:
                stop = Event()
                with ThreadPoolExecutor(max_workers=max(1, drains)) as workers, closing(connect(env)) as monitor:
                    monitor.autocommit = True
                    futures = [workers.submit(drain, env, target, stop) for _ in range(drains)]
                    samples = []
                    try:
                        foreign, _, _ = send(port, keys['west'], 'generic', 'foreign-sentinel')
                        require(foreign['customer']=='west', 'Foreign tenant did not store its own alert')
                        with ThreadPoolExecutor(max_workers=6) as http:
                            ledger.zero = start = time.monotonic()
                            if fault:
                                ledger.outage = (1., 2.5)
                                ledger.drop_resource = 'work-0006'
                            admissions = []
                            for i in range(options.events):
                                due = start + i / options.rate
                                time.sleep(max(0, due-time.monotonic()))
                                admissions.append((due, http.submit(send, port, keys['east'],
                                                   'generic' if i % 2 else 'zabbix', f'work-{i:04d}')))
                                if i % 8 == 0:
                                    samples.append(sample(monitor, durable, ledger, start))
                            measured = [(due, *future.result(timeout=20)) for due, future in admissions]
                        admitted = max(row[3] for row in measured)
                        samples.append(sample(monitor, durable, ledger, start))
                        # A serial problem, duplicate and recovery check is outside the timing population.
                        probes = [send(port, keys['east'], 'zabbix', 'history-probe', recovery=r, event_id=100+i)[0]
                                  for i,r in enumerate((False,False,True))]
                        require(len({p['id'] for p in probes}) == 1 and len({p['lastReceiveId'] for p in probes}) == 3
                                and [p['duplicateCount'] for p in probes] == [0,1,0]
                                and [p['status'] for p in probes] == ['open','open','closed'],
                                'Problem, duplicate and recovery did not retain the expected alert history')
                        deadline = time.monotonic() + max(45, options.events / 8)
                        while durable:
                            for future in futures:
                                if future.done():
                                    future.result()
                                    raise RuntimeError('Notification drainer stopped before the queue emptied')
                            state = sample(monitor, True, ledger, start)
                            samples.append(state)
                            if state['pending'] == 0:
                                break
                            if time.monotonic() >= deadline:
                                raise RuntimeError('Queue did not drain before its deadline')
                            time.sleep(.1)
                    finally:
                        stop.set()
                    workers_results = [f.result() for f in futures]
                output = reconcile(lab, sql, port, keys, mode, fault, measured, probes, ledger, start)
                output.update(mode=mode, fault=fault, repetition=repetition, observers=samples,
                              admissions_end_s=round(admitted-start,3), drain_workers=workers_results)
                return output
    finally:
        cmd('dropdb', 'shift')


def sample(conn, durable, ledger, start):
    result = {'t': round(time.monotonic()-start, 3), 'effects':ledger.effect_count()}
    if durable:
        with conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM outbox_lab.outbox WHERE NOT delivered')
            result['pending'] = cur.fetchone()[0]
    return result


def reconcile(lab, sql, port, keys, mode, fault, measured, probes, ledger, start):
    events = ledger.snapshot()
    planned = {row[1]['lastReceiveId']: row[1] for row in measured}
    probe_map = {p['lastReceiveId']: p for p in probes}
    require(len(planned) == len(measured), 'Admitted receipts were not distinct')
    observed = {a['lastReceiveId']:(a,at,n) for a,at,n in events}
    require(all(a == (planned | probe_map).get(a['lastReceiveId']) and a['customer']=='east'
                for a,at,n in events), 'Delivered payload differed from the admitted HTTP result')
    db_rows = json.loads(sql('shift', """SELECT json_agg(json_build_array(resource,id,last_receive_id,
        customer,severity,status,duplicate_count)) FROM alerts WHERE resource LIKE 'work-%'"""))
    require(sorted(db_rows)==sorted([[v[k] for k in ('resource','id','lastReceiveId','customer','severity','status',
            'duplicateCount')] for v in planned.values()]), 'Committed alert rows did not match the admissions')
    require(all(p['lastReceiveId'] in observed for p in probes), 'The healthy post-load lifecycle probe was not delivered')
    require(sql('shift', """SELECT count(*) FROM alerts WHERE customer='west' AND resource='foreign-sentinel'
              AND status='open' AND duplicate_count=0""") == '1', 'Foreign control changed')
    ident=next(iter(planned.values()))['id']
    require(request(port, keys['west'], 'GET', '/alert/'+ident)[0] == 404, 'Foreign customer could read the alert')
    missing = sum(k not in observed for k in planned)
    calls = sum(n for a,at,n in events)
    if mode != 'inline' or not fault:
        require(missing == 0,'Accepted events missing at the receiver')
    if fault:
        require(ledger.refusals and ledger.disconnected == 1,'Scheduled refusal or lost reply did not happen')
        if mode == 'inline':
            require(missing > 0 and calls == len(events),'Unexpected retry in the inline control')
        else:
            require(calls == len(events)+1,'Retry after lost response was not deduplicated')
    else:
        require(calls == len(events),'Unexpected clean-path redelivery')
    effects = [observed[a['lastReceiveId']][1] for _,a,_,_ in measured if a['lastReceiveId'] in observed]
    return {'api_return_ms':quantiles([(end-when)*1000 for when,_,_,end in measured]),
            'api_service_ms':quantiles([(end-began)*1000 for _,_,began,end in measured]),
            'downstream_effect_ms':quantiles([(observed[a['lastReceiveId']][1]-when)*1000
                 for when,a,_,_ in measured if a['lastReceiveId'] in observed]),
            'last_downstream_effect_s':round(max(effects)-start,3),'events_accepted':len(measured),
            'missing_at_sink':missing,'sink_refusals':ledger.refusals,'lost_responses':ledger.disconnected,
            'downstream_unique_with_probes':len(events),'downstream_committed_attempts_with_probes':calls,
            'verified_problem_duplicate_recovery':True,'foreign_control_unchanged':True}


def run(options, lab, env, key, cmd, sql, baseline, head):
    require(not subprocess.check_output(['git','-C',ROOT,'diff','--name-only',APP,head,'--','alerta']),
            'Fixture must exercise the pinned product tree')
    cases=[]
    for rep in range(options.passes):
        modes=('inline','outbox1','outbox4') if rep%2==0 else ('outbox4','outbox1','inline')
        for fault in (False,True):
            for mode in modes:
                result=trial(options,lab,env,key,cmd,sql,mode,fault,rep)
                cases.append(result)
                print(f'Qualified {mode} fault={fault} repetition={rep}',file=sys.stderr,flush=True)
    return dict(harness=head,app=APP,postgres=cmd('postgres','--version'),events_per_case=options.events,
                offered_per_s=options.rate,simulated_sink_service_ms=55,worker_threads=4,
                emitter_threads=6,queue_claim_lease_s=15,retry_s=1,cases=cases)


if __name__=='__main__':
    from functools import partial
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.add_argument('--events',type=int,choices=(160,240),default=160)
    parser.add_argument('--rate',type=int,choices=(24,32),default=32)
    parser.add_argument('--passes',type=int,choices=(1,2),default=2)
    args=parser.parse_args()
    args.rows=1000
    with tempfile.TemporaryDirectory(prefix='fp-delivery-') as tmp:
        print(json.dumps(matrix(Path(tmp), args, experiment=partial(run,args),baseline=APP)))
