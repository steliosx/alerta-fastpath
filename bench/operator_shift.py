"""Replay a service desk and senders together on disposable PostgreSQL clones."""

import argparse
import json
import socket
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from functools import partial
from http.client import HTTPConnection
from itertools import count
from pathlib import Path
from urllib.parse import urlencode
from uuid import NAMESPACE_DNS, uuid5

from pool_matrix import command, daemon, db_url, matrix, wait_ready
from duplicate_ingest import metrics

BASELINE = 'f61981bf5da353cfeb117b45bed465ac76e0bd9e'
WORKERS = 2
SLOTS = 4


@contextmanager
def worker(lab, env, directory, key, name, options, *, database='shift'):
    """Start one four-thread process. The compare arms always have eight slots."""
    variant = directory.name
    options_file = lab / (name + '.conf.py')
    options_file.write_text((lab / 'conf.py').read_text() + '\n' + options)
    runtime_env = dict(env, DATABASE_URL=db_url(database, lab), PYTHONPATH=str(directory),
                       LAB_CHECKOUT=str(directory), LAB_ARM=variant, LAB_POOL_SIZE=str(SLOTS),
                       ALERTA_SVR_CONF_FILE=str(options_file))
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(64)
        port = listener.getsockname()[1]
        args = [str(Path(sys.executable).parent / 'gunicorn'), '--workers', '1', '--threads',
                str(SLOTS), '--bind', f'fd://{listener.fileno()}', 'lab_app:create_app()']
        with daemon(args, runtime_env, lab, lab / (name + '.log'), (listener.fileno(),)) as proc:
            wait_ready(proc, lambda: request(port, key, 'GET', '/alerts/count')[0] == 200)
            yield port


def request(port, key, method, route, payload=None, *, response_headers=None):
    conn = HTTPConnection('127.0.0.1', port, timeout=15)
    try:
        body = None if payload is None else json.dumps(payload).encode()
        conn.request(method, route, body=body, headers={'Content-Type': 'application/json',
                     'Authorization': 'Key ' + key, 'Accept': 'application/json'})
        response = conn.getresponse()
        if response_headers is not None:
            response_headers.update(response.getheaders())
        raw = response.read(2 * 1024 * 1024)
        if response.getheader('Content-Type', '').startswith('application/json'):
            return response.status, json.loads(raw)
        return response.status, {}
    finally:
        conn.close()


def checked(port, key, method, path, payload=None):
    status, result = request(port, key, method, path, payload)
    if status not in (200, 201) or result.get('status') != 'ok':
        raise RuntimeError(f'{method} {path.split("?")[0]} returned HTTP {status}')
    return result


def stable_id(label):
    return str(uuid5(NAMESPACE_DNS, 'synthetic.fastpath.invalid/' + label))


def alert(resource, receive_id):
    return dict(id=receive_id, resource=resource, event='ShiftIncident', severity='major',
                service=['ServiceDesk'], environment='Development', origin='shift-lab')


def distribution(samples):
    ordered = sorted(samples)
    if not ordered:
        return {'n': 0}
    return {'n': len(samples), **metrics(ordered, 1)['latency_ms']}


def timed(fn, *args):
    start = time.monotonic()
    result = fn(*args)
    return result, time.monotonic() - start


def wait_visible(reader, route, resource, expected_id, state=None):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        response = reader('GET', route + '?' + urlencode({'resource': resource, 'page-size': 10}))
        for row in response['alerts']:
            if row['id'] == expected_id and (state is None or row['status'] == state):
                return time.monotonic()
        time.sleep(.025)
    raise RuntimeError('Desk did not observe the expected state before deadline')


def exercise(ports, key, sql, *, candidate, reserved, cycles):
    sequence = count()
    def desk(which, method, path, payload=None):
        port = ports[which if reserved else next(sequence) % len(ports)]
        return checked(port, key, method, path, payload)
    operator = partial(desk, 0)
    sender = partial(desk, 1)
    route = '/alerts/queue' if candidate else '/alerts'

    timings = {k: [] for k in ('arrival_to_visible', 'search_to_correct_result', 'ack_to_readback',
                               'ack_response_to_peer_visible', 'background_duplicate')}
    packet_count = 0
    payload_text = 'synthetic ticket context ' * 64
    for cycle in range(cycles):
        resource = f'shift-desk-{cycle}'
        identity = stable_id(resource)
        with ThreadPoolExecutor(max_workers=9) as workers:
            start = time.monotonic()
            seen = workers.submit(wait_visible, operator, route, resource, identity)
            new = sender('POST', '/alert', dict(alert(resource, identity), text=payload_text))
            if new['alert']['id'] != identity:
                raise RuntimeError('Unexpected alert on intake')
            timings['arrival_to_visible'].append(seen.result() - start)

            # Pick different sender resources so the experiment measures worker
            # contention without confounding it with a same-row mutation race.
            resources = [f'shift-sender-{cycle}-{i}' for i in range(8)]
            for name in resources:
                sender('POST', '/alert', alert(name, stable_id(name)))
            gate = threading.Barrier(len(resources) + 1)
            def send_burst(name):
                gate.wait(timeout=10)
                samples = []
                for i in range(4):
                    received = stable_id(name + '-' + str(i))
                    result, elapsed = timed(sender, 'POST', '/alert', alert(name, received))
                    row = result['alert']
                    if (row['id'], row['lastReceiveId'], row['duplicateCount']) != (stable_id(name), received, i+1):
                        raise RuntimeError('Sender readback mismatch')
                    samples.append(elapsed)
                return samples
            jobs = [workers.submit(send_burst, name) for name in resources]
            gate.wait(timeout=10)
            _, elapsed = timed(wait_visible, operator, route, resource, identity)
            timings['search_to_correct_result'].append(elapsed)
            start = time.monotonic()
            operator('PUT', '/alert/' + identity + '/status', {'status': 'ack', 'text': 'Shift test'})
            returned = time.monotonic()
            # An independent desk connection reads the writer. In the reserved
            # arm both operators route to the interactive worker.
            other = partial(checked, ports[0 if reserved else 1], key)
            observed = workers.submit(wait_visible, other, route, resource, identity, 'ack')
            if operator('GET', '/alert/' + identity)['alert']['status'] != 'ack':
                raise RuntimeError('Acknowledgement readback disagreed')
            timings['ack_to_readback'].append(time.monotonic() - start)
            timings['ack_response_to_peer_visible'].append(observed.result() - returned)
            for job in jobs:
                timings['background_duplicate'].extend(job.result())
                packet_count += 4
    stored = sql('shift', """SELECT count(*), count(*) FILTER (WHERE status='ack'), sum(duplicate_count)
                           FROM alerts WHERE event='ShiftIncident'""")
    if stored != f'{cycles * 9}|{cycles}|{packet_count}':
        raise RuntimeError('Independent shift reconciliation failed')
    return dict(millis={k: distribution(v) for k, v in timings.items()},
                reconciled={'alerts': cycles*9, 'acknowledged': cycles, 'duplicates': packet_count})


def run(args, lab, env, key, cmd, sql, baseline, source):
    arms = [('legacy', False, False), ('queue_shared', True, False), ('queue_reserved', True, True)]
    results = []
    for rep in range(args.repetitions):
        for arm, candidate, reserved in arms[rep % len(arms):] + arms[:rep % len(arms)]:
            if args.only and arm != args.only:
                continue
            cmd('createdb', '-T', 'seed', 'shift')
            try:
                directory = lab / ('candidate' if candidate else 'baseline')
                with ExitStack() as servers:
                    ports = [servers.enter_context(worker(lab, env, directory, key, str(i), ''))
                             for i in range(WORKERS)]
                    result = exercise(ports, key, sql, candidate=candidate, reserved=reserved, cycles=args.cycles)
                results.append(dict(rep=rep, arm=arm, **result))
                print(f'Passed shift repetition {rep+1}: {arm}', file=sys.stderr, flush=True)
            finally:
                cmd('dropdb', '--force', 'shift')
    return {'baseline': baseline, 'source': source, 'rows': args.rows, 'cycles': args.cycles,
            'postgres': cmd('postgres', '--version'), 'schema': 1, 'results': results}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    parser.add_argument('--rows', type=int, choices=(1000, 100000), default=1000)
    parser.add_argument('--cycles', type=int, choices=range(1, 65), default=8)
    parser.add_argument('--repetitions', type=int, choices=range(1, 5), default=3)
    parser.add_argument('--only', choices=('legacy','queue_shared','queue_reserved'))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='shift-') as folder:
        data = matrix(Path(folder), args, experiment=partial(run, args), baseline=BASELINE)
        print(json.dumps(data, separators=(',', ':')))
