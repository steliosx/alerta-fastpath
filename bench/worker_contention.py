"""Multiprocess worker and scrape experiment used by worker_metrics_trial --contention."""
import json
import logging
import math
import multiprocessing
import os
import platform
import secrets
import subprocess
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
from pathlib import Path

from alerta.database.backends.postgres.pool import timing_log
from alerta.fastpath import create_app
from alerta.models.key import ApiKey
from bench.worker_metrics_trial import Stages
from fastpath_tests.test_pool_postgres import DATABASE, PgLab


def quantiles(values):
    if not values:
        return {'n': 0, 'p50_ms': None, 'p95_ms': None}
    ordered = sorted(values)
    return {'n': len(ordered), 'p50_ms': round(ordered[math.ceil(len(values)*.50)-1], 3),
            'p95_ms': round(ordered[math.ceil(len(values)*.95)-1], 3)}


def process_worker(controls, replies, config, keys, index, workers, cycles, period, rows):
    try:
        app = create_app(config)
        slots = app.extensions['alerta.postgres'].pool.worker().slots
        pool_size = 4 // workers
        roles = [(family, ident) for family in ('foreground', 'scrape')
                 for ident in range(index*pool_size, (index+1)*pool_size)]
        tracer = Stages()
        timing_log.disabled = False
        timing_log.propagate = False
        timing_log.setLevel(logging.INFO)
        timing_log.addHandler(tracer)
        for family, ident in roles:
            token = keys[ident + (4 if family == 'scrape' else 0)]
            reply = app.test_client().get('/management/status', headers={'Authorization': 'Key '+token})
            assert reply.status_code == 200

        def drain_resets():
            for _ in range(pool_size):
                if not slots.acquire(timeout=5):
                    raise RuntimeError('pool reset timeout')
            for _ in range(pool_size):
                slots.release()

        def series(family, ident, schedule, start):
            client = app.test_client()
            key = keys[ident + (4 if family == 'scrape' else 0)]
            response = []
            for epoch in range(cycles):
                offset = ident * period / 4 if family == 'scrape' and schedule == 'staggered' else 0
                target = start + epoch*period + offset
                time.sleep(max(0, target-time.monotonic()))
                entered = time.monotonic()
                if family == 'foreground':
                    path = '/alerts/count'
                else:
                    path = ('/management/status','/management/metrics')[(ident+epoch) % 2]
                reply = client.get(path, headers={'Authorization': 'Key '+key})
                if reply.status_code == 200:
                    if family == 'foreground':
                        assert reply.json['total'] == rows
                    elif path.endswith('/status'):
                        assert [v['value'] for v in reply.json['metrics'] if v['group']=='alerts' and v['name']=='total'] == [rows]
                    else:
                        assert f'alerta_alerts_total {rows}' in reply.get_data(as_text=True).splitlines()
                elif reply.status_code != 503 or reply.json['code'] != 503:
                    raise AssertionError((path,reply.status_code))
                response.append((family,epoch,1000*(entered-start),1000*(entered-target),1000*(time.monotonic()-entered),reply.status_code))
            return response

        with ThreadPoolExecutor(max_workers=len(roles)) as threads:
            replies.put(('ready', index, os.getpid()))
            while True:
                item = controls.get(timeout=60)
                if item is None:
                    break
                schedule, start = item
                drain_resets()
                tracer.values.clear()
                futures = [threads.submit(series, f, i, schedule, start) for f,i in roles if f == 'foreground' or schedule != 'alone']
                records = [item for future in futures for item in future.result(timeout=15)]
                drain_resets()
                replies.put(('result', index, (records, dict(tracer.values))))
        app.extensions['alerta.postgres'].pool.worker().executor.shutdown(wait=True)
    except BaseException:
        replies.put(('error',index,traceback.format_exc()))
        raise


def layout(lab, config, keys, workers, cycles, period, rows, reverse):
    context = multiprocessing.get_context('spawn')
    config = {**config, 'FASTPATH_POOL_SIZE': 4 // workers}
    channels = []
    children = []
    replies = context.Queue()
    layout_result = {}
    try:
        pids = set()
        for i in range(workers):
            channel = context.Queue()
            channels.append(channel)
            child = context.Process(target=process_worker, args=(channel,replies,config,keys,i,workers,cycles,period,rows))
            child.start()
            children.append(child)
            message, ident, payload = replies.get(timeout=25)
            if message != 'ready' or ident != i:
                raise RuntimeError(payload)
            pids.add(payload)
        assert len(pids) == workers
        schedules = ['alone','aligned','staggered']
        for schedule in reversed(schedules) if reverse else schedules:
            start = time.monotonic() + .25
            for channel in channels:
                channel.put((schedule, start))
            records, stages = [], {}
            for _ in children:
                message, _, payload = replies.get(timeout=40)
                if message != 'result':
                    raise RuntimeError(payload)
                batch, values = payload
                records.extend(batch)
                for stage, samples in values.items():
                    stages.setdefault(stage, []).extend(samples)
            report = {}
            for family in ('foreground', 'scrape'):
                series = [r for r in records if r[0] == family]
                assert len(series) == (0 if schedule=='alone' and family=='scrape' else 4*cycles)
                report[family] = {'completed':len(series),'503':sum(r[-1] == 503 for r in series),
                                  'successful_latency':quantiles([r[-2] for r in series if r[-1] == 200]),
                                  'dispatch_lateness':quantiles([r[3] for r in series])}
            spreads = []
            for epoch in range(cycles):
                arrivals = [r[2] for r in records if r[0]=='scrape' and r[1]==epoch]
                if arrivals:
                    spreads.append(max(arrivals)-min(arrivals))
            report['scrape_wave_span'] = quantiles(spreads)
            report['pool_stages'] = {k: quantiles(v) for k,v in stages.items()}
            layout_result[schedule] = report
    finally:
        for channel in channels:
            channel.put(None)
        for child in children:
            child.join(5)
            if child.is_alive():
                child.terminate()
                child.join(2)
        for channel in channels + [replies]:
            channel.close()
    return layout_result


def run_contention(args):
    root = Path(__file__).resolve().parents[1]
    with ExitStack() as cleanup:
        class Resources:
            addCleanup = staticmethod(cleanup.callback)
        lab = PgLab(Resources())
        config = {'DATABASE_URL':lab.uri(),'DATABASE_NAME':DATABASE,'DATABASE_SCHEMA':'pool_test',
                  'DATABASE_RAISE_ON_ERROR':True,'AUTH_REQUIRED':True,'ALLOW_READONLY':False,
                  'DEBUG':False,'SECRET_KEY':secrets.token_hex(32),'PLUGINS':[],'AUDIT_URL':None,
                  'LOG_LEVEL':'CRITICAL','FASTPATH_POOL_SIZE':0,'FASTPATH_POOL_TIMEOUT':.3,
                  'FASTPATH_TIMER_BATCH_SIZE':8,'FASTPATH_MONITOR_SNAPSHOT':True,'FASTPATH_POOL_TIMING':True}
        app = create_app(config)
        with app.test_request_context('/'):
            keys = [ApiKey(user=f'worker-lab-{i}',scopes=['admin']).create().key for i in range(8)]
        with closing(lab.connect('a')) as conn, conn.cursor() as cur:
            cur.execute("""
                INSERT INTO pool_test.alerts(id,resource,event,environment,severity,status)
                SELECT i::text,i::text,'disk','Production','major','open' FROM generate_series(1,%s) i
            """, (args.rows,))
            conn.commit()
        cycles, period = 12, .16
        order = [4,2,1] if args.reverse else [1,2,4]
        paths = ['bench/worker_contention.py', 'bench/worker_metrics_trial.py', 'alerta/database/backends/postgres/pool.py']
        result = {'git_head':subprocess.check_output(['git','rev-parse','HEAD'], cwd=root,text=True).strip(),
                  'source_sha256':{p:sha256((root/p).read_bytes()).hexdigest() for p in paths},
                  'python':platform.python_version(),'postgres':lab.query('a','SHOW server_version')[0][0],
                  'method':'separate Flask OS processes, threaded test clients, private PostgreSQL Unix sockets',
                  'pool_budget':4,'threads_total':8,'pool_timeout_seconds':.3,'cycles':cycles,'period_seconds':period,
                  'rows':args.rows,'order_workers':order,'layouts':{}}
        for workers in order:
            result['layouts'][f'{workers}w_{8//workers}t_{4//workers}p'] = layout(
                lab, config, keys, workers, cycles, period, args.rows, args.reverse)
        args.output.write_text(json.dumps(result,indent=2)+'\n')
