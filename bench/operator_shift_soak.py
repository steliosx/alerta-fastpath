"""Run a manually paced operator shift against an isolated, loopback-only Fastpath instance."""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import partial
from http.client import HTTPConnection
import json
import math
import os
from pathlib import Path
import re
import signal
from statistics import median
import sys
from tempfile import TemporaryDirectory
from threading import Event, Lock
from time import CLOCK_BOOTTIME, clock_gettime, monotonic
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parent))
from essential_receivers import PROFILE
from operator_shift import alert, request, stable_id, worker
from pool_matrix import command, db_url, matrix, row_id

MAX_SECONDS = 8 * 3600
MAX_REQUESTS = 20000
SOCKET_TIMEOUT = 10
POOL = 4
WRITER = 'west.desk@example.invalid'
KEYS = {'west': (WRITER, 'west', ('read:alerts', 'write:alerts')),
        'east': ('east.desk@example.invalid', 'east', ('read:alerts',)),
        'intake': ('intake@example.invalid', 'west', ('read:alerts', 'write:alerts', 'write:webhooks'))}


def elapsed_clock():
    # Linux BOOTTIME includes suspension; expired appointments never replay.
    return clock_gettime(CLOCK_BOOTTIME)


def wait_until(stop, deadline):
    while not stop.is_set():
        remaining = deadline - elapsed_clock()
        if remaining <= 0:
            return False
        stop.wait(min(remaining, 5))
    return True


class Failure(Exception):
    """Only fixed harness diagnostics can go into the journal."""


def limits(args):
    if not (30 <= args.seconds <= MAX_SECONDS and 2 <= args.desk_seconds <= 300
            and 3 <= args.intake_seconds <= 900 and 1 <= args.ack_every <= 100
            and 10 <= args.checkpoint_seconds <= 900 and 1 <= args.max_requests <= MAX_REQUESTS):
        raise ValueError('Duration, interval or request limit out of range')
    desks = math.ceil(args.seconds / args.desk_seconds)
    intake = math.ceil(args.seconds / args.intake_seconds)
    targets = math.ceil(desks / args.ack_every)
    # One paged read per desk slot, plus ACK and detail per ACK slot;
    # both ingest routes submit a packet and verify its receipt in each intake slot.
    maximum = desks * 2 + targets * 2 + intake * 4
    if maximum > args.max_requests:
        raise ValueError('The configured pace exceeds the maximum workload HTTP request count')
    if desks < 2 or intake < 2:
        raise ValueError('Each desk and each duplicate flow needs at least two scheduled slots')
    return targets, maximum


def latency(values):
    if not values:
        return {'n': 0}
    ordered = sorted(values)
    return {'n': len(values), 'median_ms': round(median(values), 3),
            'max_ms': round(ordered[-1], 3),
            'p95_ms': round(ordered[math.ceil(len(values) * .95) - 1], 3) if len(values) >= 20 else None}


def memory_trend(samples):
    if len(samples) < 2:
        return None
    x = [row['at_s'] / 3600 for row in samples]
    y = [row['worker_rss_kib'] / 1024 for row in samples]
    mx, my = sum(x) / len(x), sum(y) / len(y)
    denom = sum((t - mx) ** 2 for t in x)
    return {'n': len(x), 'elapsed_s': round((x[-1] - x[0]) * 3600, 3),
            'first_mib': y[0], 'last_mib': y[-1], 'peak_sample_mib': max(y),
            'ols_mib_per_hour': round(sum((t-mx)*(v-my) for t,v in zip(x,y))/denom, 4) if denom else None}


class Journal:
    def __init__(self, path):
        self.file = os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), 'w')
        self.seq = 0

    def add(self, kind, **fields):
        data = dict(seq=self.seq, utc=datetime.now(timezone.utc).isoformat(), kind=kind,
                    status='complete' if kind == 'complete' else 'partial', **fields)
        self.file.write(json.dumps(data, separators=(',', ':'), allow_nan=False) + '\n')
        self.file.flush()
        os.fsync(self.file.fileno())
        self.seq += 1


def request_body(port, key, method, path, body, timeout):
    connection = HTTPConnection('127.0.0.1', port, timeout=timeout)
    try:
        connection.request(method, path, body=json.dumps(body).encode() if body is not None else None,
                           headers={'Authorization':'Key '+key, 'Content-Type':'application/json',
                                    'Accept':'application/json', 'Accept-Encoding':'identity'})
        resp = connection.getresponse()
        raw = resp.read(2 * 1024 * 1024 + 1)
        if len(raw) > 2 * 1024 * 1024:
            raise Failure('response_too_large')
        if resp.status not in (200, 201):
            raise Failure('workload_http_' + str(resp.status))
        data = json.loads(raw)
        if data.get('status') != 'ok':
            raise Failure('invalid_workload_status')
        return data
    finally:
        connection.close()


def create_keys(lab, env, seconds):
    result = {}
    for role, (login, customer, scopes) in KEYS.items():
        argv = [str(Path(sys.executable).parent/'alertad'), 'key', '--force', '--username', login,
                '--customer', customer, '--duration', str(seconds + 900)]
        for scope in scopes:
            argv += ['--scope', scope]
        key = command(argv, dict(env, DATABASE_URL=db_url('shift', lab), PYTHONPATH=str(lab/'candidate')), lab)
        if not re.fullmatch(r'[A-Za-z0-9_-]{40}', key) or key in result.values():
            raise Failure('key_provisioning_failed')
        result[role] = key
    return result


def seed(sql, targets):
    sql('shift', f"""
        UPDATE alerts SET event=CASE WHEN split_part(resource,'-',2)::int <= {targets} THEN 'SoakAckTarget'
            WHEN split_part(resource,'-',2)::int <= {targets+12} THEN 'SoakEast' ELSE 'SoakWest' END,
            customer=CASE WHEN split_part(resource,'-',2)::int BETWEEN {targets+1} AND {targets+12}
                          THEN 'east' ELSE 'west' END, severity='major';
        UPDATE alerts SET history=ARRAY[ROW(id,event,severity,status,'1','shift fixture','new',
                                              update_time,'seed',86400)::history];
        ANALYZE alerts""")


class State:
    def __init__(self, port, keys, args, stop):
        self.port, self.keys, self.args, self.stop = port, keys, args, stop
        self.start = elapsed_clock()
        self.active_start = monotonic()
        self.end = self.start + args.seconds
        self.events, self.acked = [], set()
        self.flows = {name:{'id':None, 'last':None, 'receipts':set()} for name in ('ordinary','generic')}
        self.requests = 0
        self.lock = Lock()
        self.error = None
        self.completed_slots = defaultdict(int)

    def call(self, who, phase, method, path, body=None):
        now = elapsed_clock()
        if self.stop.is_set() or now >= self.end:
            raise Failure('workload_cutoff_during_cycle')
        with self.lock:
            if self.requests >= self.args.max_requests:
                raise Failure('request_cap')
            self.requests += 1
        result = request_body(self.port, self.keys[who], method, path, body, min(SOCKET_TIMEOUT, self.end-now))
        done = elapsed_clock()
        with self.lock:
            self.events.append((done-self.start, phase, (done-now)*1000))
        return result

    def desk(self, role, slot):
        history = slot % 2 == 1
        path = '/alerts/history' if history else '/alerts/queue'
        data = self.call(role, role + ('_history' if history else '_queue'), 'GET', path+'?page-size=8')
        rows = data['history' if history else 'alerts']
        if not 1 <= len(rows) <= 8 or any(r['customer'] != role for r in rows):
            raise Failure('desk_scope_or_empty_page')
        if role == 'west' and slot % self.args.ack_every == 0:
            ident = row_id(1 + slot // self.args.ack_every)
            self.call(role, 'west_ack', 'PUT', '/alert/'+ident+'/action',
                      {'action':'ack','text':'shift acknowledgement'})
            row = self.call(role, 'west_ack_readback', 'GET', '/alert/'+ident)['alert']
            if (row['id'], row['customer'], row['status']) != (ident, 'west', 'ack') or ident in self.acked:
                raise Failure('ack_readback_or_repeated_target')
            self.acked.add(ident)

    def intake(self, slot):
        for name in self.flows:
            if name == 'ordinary':
                expected = stable_id('soak-receipt-'+str(slot))
                body = dict(alert('soak-ordinary', expected), event='SoakIngest')
                path = '/alert'
            else:
                expected = None
                body = {'alarm':'SoakIngest', 'state':'Error', 'object':{'name':'soak-generic'}}
                path = '/webhooks/generic/veeam'
            row = self.call('intake', name+'_submit', 'POST', path, body)['alert']
            flow = self.flows[name]
            count = len(flow['receipts'])
            ident, receipt = row['id'], row['lastReceiveId']
            if (str(UUID(ident)) != ident or str(UUID(receipt)) != receipt or receipt in flow['receipts']
                    or expected is not None and receipt != expected or count == 0 and ident != receipt
                    or count and ident != flow['id']):
                raise Failure('unexpected_receipt_identity')
            wanted = (ident, receipt, 'west', 'soak-'+name, count, bool(count))
            observed = self.call('intake', name+'_readback', 'GET', '/alert/'+ident)['alert']
            for item in (row, observed):
                if tuple(item[k] for k in ('id','lastReceiveId','customer','resource','duplicateCount','repeat')) != wanted:
                    raise Failure('duplicate_receipt_or_count_mismatch')
            flow['receipts'].add(receipt)
            flow['id'], flow['last'] = ident, receipt

    def paced(self, name, interval, work):
        slot = 0
        try:
            while not self.stop.is_set():
                due = self.start + slot * interval
                if due >= self.end or wait_until(self.stop, due) or elapsed_clock() >= self.end:
                    break
                work(slot)
                self.completed_slots[name] += 1
                # Advance to the next future wall slot, without replaying missed work.
                slot = max(slot + 1, math.ceil((elapsed_clock() - self.start) / interval))
        except Exception as exc:
            with self.lock:
                if self.error is None:
                    self.error = str(exc) if isinstance(exc, Failure) else type(exc).__name__
            self.stop.set()

    def summary(self, since=0):
        with self.lock:
            events = self.events[since:]
            requests = self.requests
        samples = defaultdict(list)
        for _, phase, elapsed in events:
            samples[phase].append(elapsed)
        return since+len(events), {'requests_started_total': requests, 'responses_in_window':len(events),
                                  'latency':{phase:latency(values) for phase, values in samples.items()}}


def telemetry(lab, sql, start, original_pid):
    pid = int((lab/'soak-worker.pid').read_text())
    if pid != original_pid:
        raise Failure('gunicorn_worker_restarted')
    contents = Path(f'/proc/{pid}/status').read_text()
    rss = int(re.search(r'^VmRSS:\s+(\d+) kB', contents, re.MULTILINE)[1])
    hwm = int(re.search(r'^VmHWM:\s+(\d+) kB', contents, re.MULTILINE)[1])
    facts = sql('postgres', """SELECT count(*), count(*) FILTER(WHERE state='active'),
        (SELECT sessions FROM pg_stat_database WHERE datname='shift')
        FROM pg_stat_activity WHERE datname='shift' AND backend_type='client backend'
          AND application_name='fastpath_shift_soak'""")
    connections, active, sessions = map(int, facts.split('|'))
    if not 1 <= connections <= POOL or active > connections:
        raise Failure('native_connection_count_out_of_bounds')
    return {'at_s':round(elapsed_clock()-start,3), 'worker_rss_kib':rss, 'worker_hwm_kib':hwm,
            'native_connections':connections,'native_active':active,'database_sessions':sessions}


def reconcile(sql, state, targets):
    rows = sql('shift', """SELECT a.id, a.customer, a.status, a.duplicate_count, cardinality(a.history),
            (SELECT count(*) FROM unnest(a.history) h WHERE h.type='ack' AND h.status='ack'
                    AND h."user"='west.desk@example.invalid' AND h.text='shift acknowledgement')
            FROM alerts a WHERE a.event IN ('SoakAckTarget','SoakEast','SoakWest')""")
    checked = set()
    for line in rows.splitlines():
        ident, tenant, status, dup, history, ack = line.split('|')
        done = ident in state.acked
        if (status,dup,history,ack) != ('ack' if done else 'open','0','2' if done else '1','1' if done else '0'):
            raise Failure('persisted_ack_history_or_decoy_mismatch')
        checked.add((ident,tenant))
    expected = {(row_id(i),'east' if targets < i <= targets+12 else 'west') for i in range(1,targets+25)}
    if checked != expected or not state.acked or not state.acked <= {row_id(i) for i in range(1,targets+1)}:
        raise Failure('wrong_fixture_membership')
    rows = sql('shift', "SELECT resource,id,last_receive_id,customer,duplicate_count FROM alerts WHERE event='SoakIngest'")
    persisted = {fields[0]:fields[1:] for fields in (line.split('|') for line in rows.splitlines())}
    if len(rows.splitlines()) != 2:
        raise Failure('wrong_number_of_persisted_ingest_alerts')
    receipts = {}
    for name, flow in state.flows.items():
        n = len(flow['receipts'])
        if n < 2 or persisted.get('soak-'+name) != [flow['id'],flow['last'],'west',str(n-1)]:
            raise Failure('final_duplicate_reconciliation')
        receipts[name] = {'verified_receipts':n,'duplicates':n-1}
    if state.flows['ordinary']['receipts'] & state.flows['generic']['receipts']:
        raise Failure('receipt_reused_across_flows')
    return {'verified_ack_targets':len(state.acked), 'verified_fixture_rows':len(checked), 'ingest':receipts}


def experiment(args, journal, stop, targets, lab, env, key, cmd, sql, baseline, head):
    if stop.is_set():
        raise Failure('interrupted_during_setup')
    cmd('createdb','-T','seed','shift')
    with (lab/'conf.py').open('a') as conf:
        conf.write(f"\nADMIN_USERS = {[item[0] for item in KEYS.values()]!r}\n")
    keys = create_keys(lab,env,args.seconds)
    seed(sql,targets)
    # Observe the real worker, not the Gunicorn master. Read /proc from the
    # benchmark process; no diagnostic route or application timer is installed.
    with (lab/'lab_app.py').open('a') as wrapper:
        wrapper.write("\n_original_factory=create_app\ndef create_app():\n    app=_original_factory()\n"
                      f"    Path({str(lab/'soak-worker.pid')!r}).write_text(str(os.getpid()))\n    return app\n")
    options = (f"CUSTOMER_VIEWS = True\nFASTPATH_INBOUND_PROFILES = {PROFILE!r}\nFASTPATH_OUTBOUND_TARGETS = {{}}\n"
               f"FASTPATH_SKIP_UNCHANGED_ACTION_METADATA = {args.skip_unchanged_metadata!r}")
    with worker(lab, dict(env,PGAPPNAME='fastpath_shift_soak'), lab/'candidate', key, 'soak', options) as port:
        if (request(port,keys['east'],'GET','/alert/'+row_id(1))[0] != 404 or
            request(port,keys['west'],'GET','/alert/'+row_id(targets+1))[0] != 404 or
            request(port,keys['east'],'PUT','/alert/'+row_id(1)+'/action',{'action':'ack'})[0] != 403):
            raise Failure('cross_tenant_or_readonly_preflight')
        if stop.is_set():
            raise Failure('interrupted_during_setup')
        pid = int((lab/'soak-worker.pid').read_text())
        state = State(port,keys,args,stop)
        samples = [telemetry(lab,sql,state.start,pid)]
        journal.add('started',source=head, postgres=cmd('postgres','--version'), fixture_targets=targets,
                    pool_size=POOL, tenant_preflight=True, telemetry=samples[0], measured_workers=1)
        cursor = 0
        with ThreadPoolExecutor(max_workers=3) as executor:
            executor.submit(state.paced,'west',args.desk_seconds,partial(state.desk,'west'))
            executor.submit(state.paced,'east',args.desk_seconds,partial(state.desk,'east'))
            executor.submit(state.paced,'intake',args.intake_seconds,state.intake)
            due = state.start + args.checkpoint_seconds
            try:
                while not wait_until(stop, min(due, state.end)):
                    if elapsed_clock() >= state.end:
                        break
                    samples.append(telemetry(lab,sql,state.start,pid))
                    cursor, window = state.summary(cursor)
                    journal.add('window',telemetry=samples[-1],**window)
                    due = state.start + (1+int((elapsed_clock()-state.start)//args.checkpoint_seconds))*args.checkpoint_seconds
            finally:
                # Wake sleeping clients on interruption/measurement failure. At a
                # normal cutoff their final in-flight HTTP request is time-bounded.
                if elapsed_clock() < state.end:
                    stop.set()
        elapsed = elapsed_clock() - state.start
        awake = monotonic() - state.active_start
        samples.append(telemetry(lab,sql,state.start,pid))
        _, window = state.summary(cursor)
        journal.add('window',telemetry=samples[-1],**window)
        if state.error or stop.is_set() or elapsed < args.seconds:
            raise Failure(state.error or 'interrupted')
        verified = reconcile(sql,state,targets)
        _, totals = state.summary()
        for role in ('east','west'):
            if any(name not in totals['latency'] for name in (role+'_queue',role+'_history')):
                raise Failure('incomplete_desk_read_coverage')
        planned = {'east': math.ceil(args.seconds / args.desk_seconds),
                   'west': math.ceil(args.seconds / args.desk_seconds),
                   'intake': math.ceil(args.seconds / args.intake_seconds)}
        missed = {name: planned[name] - state.completed_slots[name] for name in planned}
        return dict(actual_workload_wall_s=round(elapsed, 3), awake_workload_s=round(awake, 3),
                    measured_request_cap=args.max_requests, scheduled_slots=planned,
                    completed_slots=dict(state.completed_slots), missed_slots=missed, memory=memory_trend(samples),
                    observed_peak_native_connections=max(r['native_connections'] for r in samples),
                    database_sessions_delta=samples[-1]['database_sessions']-samples[0]['database_sessions'],
                    pool_size=POOL, **totals, verified=verified)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.add_argument('--journal',type=Path,required=True,help='New append-only JSONL path; existing files are refused')
    parser.add_argument('--seconds',type=int,default=60)
    parser.add_argument('--desk-seconds',type=int,default=3)
    parser.add_argument('--intake-seconds',type=int,default=6)
    parser.add_argument('--ack-every',type=int,default=3,help='West desk slots per distinct ACK target')
    parser.add_argument('--checkpoint-seconds',type=int,default=15)
    parser.add_argument('--max-requests',type=int,default=MAX_REQUESTS)
    parser.add_argument('--skip-unchanged-metadata',action='store_true')
    args=parser.parse_args()
    try:
        targets, maximum=limits(args)
    except ValueError as exc:
        parser.error(str(exc))
    stop=Event()
    prev={sig:signal.signal(sig,lambda *_:stop.set()) for sig in (signal.SIGTERM,signal.SIGINT)}
    journal=Journal(args.journal)
    try:
        settings={k:v for k,v in vars(args).items() if k not in ('journal','disposable_local')}
        journal.add('requested',settings=settings, scheduled_max_requests=maximum)
        args.rows=targets+24
        with TemporaryDirectory(prefix='fp-shift-soak-') as path:
            result=matrix(Path(path),args,experiment=partial(experiment,args,journal,stop,targets))
        if stop.is_set():
            raise Failure('interrupted_during_cleanup')
        if any(result['missed_slots'].values()):
            journal.add('gapped', **result)
            raise Failure('scheduled_workload_slots_missed')
        journal.add('complete',**result)
        print(json.dumps(result,indent=2))
    except BaseException as exc:
        reason=str(exc) if isinstance(exc,Failure) else type(exc).__name__
        journal.add('stopped',reason=reason)
        raise SystemExit('Partial shift evidence: '+reason) from None
    finally:
        journal.file.close()
        for sig, handler in prev.items():
            signal.signal(sig,handler)


if __name__=='__main__':
    main()
