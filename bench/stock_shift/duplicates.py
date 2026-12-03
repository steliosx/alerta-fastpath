"""Eight authenticated senders replaying duplicates into independently installed Alerta wheels."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from run import APP_CONFIG, FASTPATH, STOCK, alert, command, db_url, ensure, matrix, request, stable_id, summary, worker

ARMS = ('stock', 'stock_index', 'fastpath_direct', 'stock_pgb', 'fastpath_pgb', 'fastpath_native')
CLIENTS = 8


def sender_keys(lab, env, rig):
    keys = []
    for _ in range(CLIENTS):
        key = command([str(rig/'fastpath/venv/bin/alertad'), 'key', '--force', '--username', 'bench@example.invalid',
                       '--scope', 'read:alerts', '--scope', 'write:alerts', '--customer', 'sender', '--duration', '14400'],
                      dict(env, DATABASE_URL=db_url('seed', lab)), lab)
        ensure(re.fullmatch(r'[\w-]{40}', key) and key not in keys, 'Disposable keys must be distinct')
        keys.append(key)
    return keys


def send(port, key, resource, parent, sequence):
    ident = parent if sequence == 0 else stable_id(f'{resource}-{sequence}')
    status, body = request(port, key, 'POST', '/alert', alert(resource, ident))
    row = body.get('alert', {})
    ensure(status == 201 and body.get('status') == 'ok' and body.get('id') == parent and
           (row.get('id'), row.get('lastReceiveId'), row.get('duplicateCount'), row.get('customer'), row.get('resource')) ==
           (parent, ident, sequence, 'sender', resource) and row.get('repeat') is (sequence > 0),
           'Stored identity, duplicate count, ownership, or receipt differs from the submitted event')
    return ident


def stream(port, key, resource, parent, start, seconds):
    time.sleep(max(0, start - time.monotonic()))
    samples = []
    last = None
    begin = time.monotonic()
    while begin < start + seconds:
        last = send(port, key, resource, parent, len(samples)+1)
        end = time.monotonic()
        samples.append(round((end-begin)*1000, 3))
        begin = end
    ensure(last is not None, 'A client completed no writes')
    return {'resource':resource, 'id':parent, 'last_receive_id':last, 'latency_ms':samples, 'end':end}


def sql_costs(sql):
    raw = sql('sample', """SELECT coalesce(json_agg(x), '[]'::json) FROM (
        SELECT CASE WHEN query ILIKE '%pg_stat_statements%' THEN 'observer'
                    WHEN query ~* '\\mkeys\\M' THEN 'credential'
                    WHEN query ~* '\\mblackouts\\M' THEN 'blackout'
                    WHEN query ~* '\\mmetrics\\M' THEN 'metrics'
                    WHEN query ILIKE '%unnest(history%' THEN 'transition history'
                    WHEN query ~* '^UPDATE alerts' THEN 'alert update'
                    WHEN query ~* '\\malerts\\M' THEN 'other alert SQL'
                    ELSE 'transaction and other' END AS stage,
               sum(calls) AS calls, sum(total_exec_time) AS execution_ms,
               sum(shared_blks_hit + shared_blks_read) AS shared_blocks
          FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
         GROUP BY 1) x""")
    return {r['stage']:{'calls':r['calls'], 'execution_ms':round(r['execution_ms'],3), 'shared_blocks':r['shared_blocks']}
            for r in json.loads(raw) if r['stage'] != 'observer'}


def cpu_limits():
    # A cgroup-v2 root may omit cpu.max altogether. Inspect our actual path
    # and all visible ancestors. Report visibility separately from affinity.
    root = Path('/sys/fs/cgroup')
    quotas = []
    readable = 0
    for line in Path('/proc/self/cgroup').read_text().splitlines():
        _, controllers, relative = line.split(':', 2)
        if controllers or '..' in Path(relative).parts:
            continue
        current = root / relative.lstrip('/')
        while current.is_relative_to(root):
            control = current / 'cpu.max'
            if control.is_file():
                value, period = control.read_text().split()
                readable += 1
                if value != 'max':
                    quotas.append(int(value) / int(period))
            if current == root:
                break
            current = current.parent
    return {'affinity_cpus': len(os.sched_getaffinity(0)), 'visible_cpu_max_controls': readable,
            'smallest_visible_finite_cpu_quota': min(quotas, default=None)}


def worker_resources(pids):
    data = {}
    for pid in pids:
        proc = Path('/proc') / str(pid)
        # Fields 14/15 (utime/stime); skip the parenthesized process name.
        ticks = (proc / 'stat').read_text().rsplit(')', 1)[1].split()
        memory = (proc / 'smaps_rollup').read_text()
        data[pid] = (int(ticks[11]) + int(ticks[12]),
                     int(re.search(r'^Pss:\s+(\d+) kB$', memory, re.M).group(1)))
    return data


def measure(arm, shared, rep, args, lab, env, keys, cmd, sql, processes=1):
    threads = CLIENTS // processes
    cmd('createdb', '-T', 'seed', 'sample')
    try:
        if arm != 'stock':
            sql('sample', 'CREATE INDEX alerts_id_pattern ON alerts(id text_pattern_ops)')
        sql('sample','ANALYZE alerts')
        with worker(arm, lab, env, args.rig, keys[0], cmd, processes=processes, threads=threads, observe=True) as (port, pids):
            clients = []
            for i in range(CLIENTS):
                resource = 'duplicate-capacity-'+str(i)
                parent = stable_id(resource)
                key = keys[0 if shared else i]
                send(port,key,resource,parent,0)
                clients.append((port,key,resource,parent))
            sql('sample','CHECKPOINT; SELECT pg_stat_statements_reset()')
            position = sql('sample','SELECT pg_current_wal_insert_lsn()')
            before = worker_resources(pids)
            start = time.monotonic()+.3
            with ThreadPoolExecutor(max_workers=CLIENTS) as executor:
                tasks = [executor.submit(stream,*client,start,args.seconds) for client in clients]
                completed = [task.result() for task in tasks]
            span = max(c.pop('end') for c in completed)-start
            after = worker_resources(pids)
            cpu = [(after[pid][0] - before[pid][0]) / os.sysconf('SC_CLK_TCK') for pid in pids]
            ensure(all(value > 0 for value in cpu), 'A Gunicorn process saw no measured CPU time')
            costs = sql_costs(sql)
            wal = int(sql('sample',f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{position}')::bigint"))
        expected = sorted('|'.join((c['resource'],c['id'],c['last_receive_id'],str(len(c['latency_ms'])))) for c in completed)
        actual = sql('sample',"SELECT resource,id,last_receive_id,duplicate_count FROM alerts WHERE customer='sender' ORDER BY resource").splitlines()
        ensure(expected == actual and len(actual)==CLIENTS,'Final stored parents and counts failed independent reconciliation')
        all_samples = [ms for c in completed for ms in c['latency_ms']]
        return {'arm':arm,'key_mode':'shared' if shared else 'individual','repetition':rep+1,'elapsed_seconds':round(span,6),
                'accepted_and_reconciled':len(all_samples),'writes_per_second':round(len(all_samples)/span,3),
                'processes':processes, 'threads_per_worker':threads, 'worker_cpu_seconds':cpu,
                'pss_kib_per_worker_after':[after[pid][1] for pid in pids],
                'latency_ms':summary(all_samples),'wal_bytes':wal,'sql':costs,'clients':completed}
    finally:
        cmd('dropdb','sample')


def experiment(args, lab, env, unused, cmd, sql, stock, driver):
    (lab/'installed_app.py').write_text(APP_CONFIG)
    with (lab/'conf.py').open('a') as conf:
        conf.write("\nCUSTOMER_VIEWS=True\nFWD_DESTINATIONS=[]\nBASE_URL='https://shift.invalid'\n")
    sql('seed',"ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed','CREATE EXTENSION pg_stat_statements; DROP INDEX alerts_id_pattern; VACUUM ANALYZE alerts')
    keys = sender_keys(lab,env,args.rig)
    runs=[]
    shapes = (1, 2, 4, 8)
    arms = ('stock', 'fastpath_native')
    settings = [(processes, arm) for processes in shapes for arm in arms]
    for rep in range(args.repetitions):
        modes = (False, True) if rep == 0 else (True, False)
        order = settings if rep == 0 else list(reversed(settings))
        for shared in modes:
            for processes, arm in order:
                result = measure(arm, shared, rep, args, lab, env, keys, cmd, sql, processes)
                print(f"Verified {arm}, {processes} workers, {result['key_mode']}, repetition {rep+1}", file=sys.stderr, flush=True)
                runs.append(result)
    wheels={kind:sha256(next((args.rig/kind/'wheels').glob('*.whl')).read_bytes()).hexdigest() for kind in ('stock','fastpath')}
    return {'driver':driver,'stock':stock,'fastpath':FASTPATH,'wheel_sha256':wheels,'pg':cmd('postgres','--version'),
            'rows':args.rows,'duration_seconds':args.seconds,'clients':CLIENTS,'http_slots':8, 'native_total_slots':8,
            'cpu_environment':cpu_limits(), 'runs':runs}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local',action='store_true',required=True)
    parser.add_argument('--smoke',action='store_true')
    parser.add_argument('--rig',type=Path,required=True)
    args=parser.parse_args()
    args.rows,args.seconds,args.repetitions=(1000,2,1) if args.smoke else (100000,24,2)
    with tempfile.TemporaryDirectory(prefix='fp-stock-dup-') as path:
        print(json.dumps(matrix(Path(path),args,experiment=lambda *v:experiment(args,*v),baseline=STOCK),separators=(',',':')))
