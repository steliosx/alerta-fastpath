"""Compare exact installed renderers under bounded authenticated mixed traffic."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter, sleep

import mixed_history_senders as mixed
from indexed_history_product import http, prepare


BEFORE = 'b8bd741adaecc9a5a2874ee0d7c83933a8f73173'
AFTER = '5f786bb0cd919f035605cab291843952f4aef1bd'
ORDERS = [('before', 'after'), ('after', 'before'), ('after', 'before'), ('before', 'after')]
RATES = {'admin': 8, 'acme': 8, 'zabbix': 12, 'generic': 12}
OFFSETS = {'admin': 0, 'acme': .5, 'zabbix': .25, 'generic': .75}
DURATION = 40
ROWS = 100000
PATH = '/alerts/history?page-size=1000'


def child_pid(master_pid):
    children = Path(f'/proc/{master_pid}/task/{master_pid}/children').read_text().split()
    if len(children) != 1:
        raise ValueError('Expected one serving worker')
    return int(children[0])


def cpu_ticks(pid):
    # The suffix starts at Linux proc field 3 (state); user/system are 14/15.
    fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    return int(fields[11]), int(fields[12])


@contextmanager
def server(lab, env, arm, key):
    package = lab / {'before': 'shipped', 'after': 'projected'}[arm]
    config = dict(env, DATABASE_URL=http.db_url('active', lab), PYTHONPATH=str(package),
                  LAB_SOURCE=str(package), LAB_FLAG='on', EXPECTED_ACTIVE='yes')
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        sock.listen(32)
        port = sock.getsockname()[1]
        args = [str(Path(sys.executable).parent / 'gunicorn'), '--workers', '1', '--worker-class', 'gthread',
                '--threads', '4', '--bind', f'fd://{sock.fileno()}', 'lab_app:create_app()']
        with http.daemon(args, config, lab, lab / 'timed-gunicorn.log', (sock.fileno(),)) as master:
            http.wait_ready(master, lambda: http.transport(port, '', key)('GET', '/alerts/count')[0] == 200)
            pid = child_pid(master.pid)
            yield port, pid
            if child_pid(master.pid) != pid:
                raise ValueError('Serving worker restarted inside sample')


def history_request(port, key, oracle):
    status, body, elapsed_ms = http.wire_request(port, PATH, key)
    if status != 200:
        raise ValueError(f'history HTTP {status}')
    if len(body) != oracle['bytes'] or sha256(body).hexdigest() != oracle['sha256']:
        raise ValueError('history response disagrees with SQL-verified tenant window')
    return elapsed_ms


def sample_lane(name, start, port, keys, controls, baseline, warm_receipt, duration=DURATION):
    rate = RATES[name]
    offered = rate * duration
    offset = OFFSETS[name]
    records, errors = [], []
    seen = {warm_receipt} if warm_receipt else set()
    last_receipt = warm_receipt
    slot = 0
    while slot < offered:
        due = start + (slot + offset) / rate
        sleep(max(0, due - perf_counter()))
        begin = perf_counter()
        if begin >= due + 1 / rate:
            slot += math.floor((begin - due) * rate)
            continue
        try:
            if name in mixed.ROLES:
                wire_ms = history_request(port, keys[name], controls[name])
            else:
                alert, sent, received = mixed.sender_request(port, keys['east'], name, len(records) + 2)
                wire_ms = 1000 * (received - sent)
                last_receipt = alert['lastReceiveId']
                if alert['id'] != baseline[name][0] or last_receipt in seen:
                    raise ValueError('Invalid receipt or parent')
                seen.add(last_receipt)
        except (ValueError, OSError, KeyError) as error:
            # Error text can contain fixture configuration. Preserve safe categories and HTTP codes.
            text = str(error)
            category = text if text.startswith(('history HTTP ', name + ' HTTP status ')) else type(error).__name__
            errors.append([slot, category])
        else:
            records.append([slot, round((begin-start)*1000, 3), round(wire_ms, 3)])
        # Count every expired offer as missed, including time spent checking bodies.
        # All four lanes have one outstanding request and no catch-up queue.
        slot = max(slot + 1, math.ceil((perf_counter() - start) * rate - offset))
    return {'offered': offered, 'missed': offered-len(records)-len(errors), 'requests': records,
            'errors': errors}, seen, last_receipt


def phase(lab, env, arm, keys, controls, cur):
    with server(lab, env, arm, keys['admin']) as (port, pid):
        baseline = mixed.senders_state(cur)
        warm = {}
        for name in mixed.ROLES:
            for _ in range(3):
                history_request(port, keys[name], controls[name])
        for name in mixed.ROUTES:
            alert, _, _ = mixed.sender_request(port, keys['east'], name, 1)
            warm[name] = alert['lastReceiveId']
        ticks_before = cpu_ticks(pid)
        start = perf_counter() + .20
        with ThreadPoolExecutor(max_workers=4) as clients:
            jobs = {name: clients.submit(sample_lane, name, start, port, keys, controls, baseline, warm.get(name))
                    for name in RATES}
            outcomes = {name: job.result() for name, job in jobs.items()}
        ended = perf_counter()
        ticks_after = cpu_ticks(pid)
    durable = mixed.senders_state(cur)
    ids = set()
    verified = {}
    for name in mixed.ROUTES:
        data, receipts, last = outcomes[name]
        parent, count, stored_last, depth, digest = durable[name]
        matched = (parent == baseline[name][0] and count == len(data['requests']) + 1
                   and stored_last == last and depth == mixed.DEPTH and digest == baseline[name][-1]
                   and len(receipts) == count and not receipts.intersection(ids))
        verified[name] = {'ok': matched, 'count_including_warmup': count, 'history_depth': depth,
                          'history_sha256': digest, 'distinct_receipts_including_warmup': len(receipts)}
        ids.update(receipts)
    if mixed.scalar(cur, 'SELECT count(*) FROM alerts') != ROWS+2:
        raise ValueError('Unexpected total durable parents')
    return {'lanes': {name: data for name, (data, _, _) in outcomes.items()},
            'worker_cpu_ticks': [b-a for b, a in zip(ticks_after, ticks_before)],
            'last_return_ms': round(1000*(ended-start), 3), 'durable': verified}


def run(lab):
    changed = subprocess.check_output(['git', '-C', http.ROOT, 'diff', '--name-only', BEFORE, AFTER, '--', 'alerta'],
                                      text=True).splitlines()
    if set(changed) != {'alerta/utils/format.py', 'alerta/utils/response.py'}:
        raise ValueError('Unexpected source delta')
    build = lab / 'control-build'
    build.mkdir()
    before_wheel, _, _ = prepare(build, BEFORE, False)
    after_wheel, queries, _ = prepare(lab, AFTER, False)
    (lab / 'shipped').rename(lab / 'candidate-copy')
    (build / 'shipped').rename(lab / 'shipped')
    migration = (lab / 'shipped/alerta/sql/indexed_history.sql').read_bytes()
    if migration != (lab / 'projected/alerta/sql/indexed_history.sql').read_bytes():
        raise ValueError('Different schema migrations')
    with (lab / 'conf.py').open('a') as conf:
        conf.write(f'CUSTOMER_VIEWS = True\nFASTPATH_POOL_SIZE = 4\nFASTPATH_INBOUND_PROFILES = {mixed.PROFILE!r}\n')
    result = []
    with http.cluster(lab) as (env, sql, version):
        keys, controls = mixed.seed(lab, env, queries, sql, ROWS)
        sql(migration.decode())
        sql('VACUUM ANALYZE alerts')
        with closing(mixed.connect(lab, 'postgres')) as admin, admin.cursor() as ddl:
            for pair, order in enumerate(ORDERS, 1):
                for arm in order:
                    mixed.clone(ddl, 'active', 'sample')
                    try:
                        with closing(mixed.connect(lab, 'active')) as monitor, monitor.cursor() as cur:
                            cur.execute('CHECKPOINT')
                            record = phase(lab, env, arm, keys, controls, cur)
                    finally:
                        ddl.execute('DROP DATABASE active')
                    result.append(dict(pair=pair, arm=arm, **record))
    return {'harness': http.resolve_commit('HEAD'), 'before': BEFORE, 'after': AFTER, 'postgres': version,
            'wheels': {'before': before_wheel, 'after': after_wheel}, 'migration_sha256': sha256(migration).hexdigest(),
            'fixture_alerts': ROWS, 'page_size': mixed.SIZE, 'history_oracles': controls, 'sender_depth': mixed.DEPTH,
            'offered_per_second': RATES, 'offset_fraction_of_interval': OFFSETS, 'duration_seconds': DURATION,
            'gunicorn_workers': 1, 'threads': 4, 'native_pool': 4, 'linux_ticks_per_second': os.sysconf('SC_CLK_TCK'),
            'requests_columns': ['slot', 'start_ms_from_epoch', 'wire_ms'], 'phases': result}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    parser.parse_args()
    with TemporaryDirectory(prefix='fp-mix-render-') as tmp:
        result = run(Path(tmp))
        print(json.dumps(result, separators=(',', ':')))
        if any(lane['errors'] for r in result['phases'] for lane in r['lanes'].values()) or any(
                not state['ok'] for r in result['phases'] for state in r['durable'].values()):
            raise SystemExit('Traffic or receipt verification failed')
