"""Exercise and time the essential integrations over HTTP, private TLS and PostgreSQL."""
import argparse
import json
import secrets
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from operator_shift import BASELINE, checked, request, worker
from pool_matrix import command, db_url, matrix

PROFILE = {'veeam': {'fields': {'resource': 'object.name', 'event': 'alarm', 'severity': 'state'},
                     'severities': {'Error': 'major', 'OK': 'normal'}, 'service': 'Backup'}}


@contextmanager
def tls_sink(lab, token):
    cert, key = lab / 'test-ca.pem', lab / 'test-key.pem'
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-noenc', '-days', '1',
                    '-subj', '/CN=Fastpath synthetic loopback', '-addext', 'subjectAltName=IP:127.0.0.1',
                    '-keyout', str(key), '-out', str(cert)], check=True, capture_output=True)
    received = []
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def do_POST(self):
            size = int(self.headers['Content-Length'])
            if self.path != '/notify' or self.headers.get('Authorization') != 'Bearer ' + token or size > 65536:
                self.send_error(403)
                return
            event = json.loads(self.rfile.read(size))
            with lock:
                received.append((event, self.client_address[1], time.monotonic()))
            self.send_response(204)
            self.send_header('Content-Length', '0')
            self.end_headers()

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        handler = threading.Thread(target=server.serve_forever, daemon=True)
        handler.start()
        try:
            yield {'url': f'https://127.0.0.1:{server.server_port}/notify', 'bearer': token,
                   'ca_bundle': str(cert)}, received
        finally:
            server.shutdown()
            handler.join()


def run(args, lab, env, key, cmd, sql, baseline, source, *, serving_package=None):
    package = serving_package if serving_package is not None else lab/'candidate'
    if not __debug__:
        raise RuntimeError('Run with Python assertions enabled to check benchmark outcomes.')
    results = []
    cmd('createdb', '-T', 'seed', 'shift')
    for tenant in ('east', 'west'):
        tenant_key = command([str(Path(sys.executable).parent / 'alertad'), 'key', '--force', '--username',
                               'bench@example.invalid', '--scope', 'write:webhooks', '--scope', 'read:alerts',
                               '--customer', tenant, '--duration', '3600'],
                              dict(env, DATABASE_URL=db_url('shift', lab), PYTHONPATH=str(package)), lab)
        if tenant == 'east':
            east = tenant_key
        else:
            west = tenant_key
    token = secrets.token_hex(16)
    with tls_sink(lab, token) as (destination, received):
        opts = (f'FASTPATH_INBOUND_PROFILES = {PROFILE!r}\n'
                f'FASTPATH_OUTBOUND_TARGETS = {dict(east=destination)!r}\nCUSTOMER_VIEWS = True')
        with worker(lab, env, package, key, 'receivers', opts) as port:
            def send(tenant_key, path, body):
                return checked(port, tenant_key, 'POST', '/webhooks/' + path, body)
            packet = dict(host='node-critical', trigger_id='7', event_id='100', event_value=1, event_nseverity=5,
                          customer='west', attributes={'source_system': 'untrusted'})
            def zabbix(tenant_key, **changes):
                return send(tenant_key, 'zabbix', dict(packet, **changes))['alert']
            assert request(port, key, 'POST', '/webhooks/zabbix', packet)[0] == 403
            for path, verb, code in (('pagerduty','POST',404), ('cloudwatch','POST',404), ('zabbix','GET',405)):
                assert request(port, east, verb, '/webhooks/'+path, {})[0] == code
            first = zabbix(east)
            peer = zabbix(west)
            assert first['id'] != peer['id'] and first['customer'] == 'east' and peer['customer'] == 'west'
            assert request(port, west, 'GET', '/alert/'+first['id'])[0] == 404
            recovery = zabbix(east, event_value=0, event_id='101')
            assert recovery['id'] == first['id'] and recovery['severity'] == 'normal'
            assert len(received) == 2 and all(e[0]['customer'] == 'east' for e in received)
            template = {'alarm': 'Backup', 'state': 'Error', 'object': {'name': 'invalid-batch'}}
            assert request(port, east, 'POST', '/webhooks/generic/veeam', [template, {}])[0] == 400
            assert sql('shift', "SELECT count(*) FROM alerts WHERE resource='invalid-batch'") == '0'
            sql('shift', """INSERT INTO blackouts (id, priority, environment, resource, customer, start_time, end_time)
                    VALUES ('fixture-blackout', 1, 'Production', 'blocked-item', 'east',
                            timezone('utc',now()) - interval '1 hour', timezone('utc',now()) + interval '1 hour')""")
            mixed = [dict(template, object={'name': n}) for n in ('saved-item','blocked-item','unreached-item')]
            headers = {}
            code, reply = request(port, east, 'POST', '/webhooks/generic/veeam', mixed, response_headers=headers)
            assert headers.get('X-Fastpath-Completed-Items') == '1'
            assert code == 202 and reply['status'] == 'ok'
            assert sql('shift', "SELECT string_agg(resource, ',') FROM alerts WHERE resource LIKE '%-item'") == 'saved-item'
            assert zabbix(west, host='blocked-item')['customer'] == 'west'
            sql('shift', "DELETE FROM blackouts WHERE id='fixture-blackout'")
            send(east, 'generic/veeam', mixed)
            assert sql('shift', """SELECT count(*),sum(duplicate_count) FROM alerts
                                    WHERE resource LIKE '%-item' AND customer='east'""") == '3|1'
            for rep in range(args.repetitions):
                sizes = (32, 8, 1) if rep % 2 == 0 else (1, 8, 32)
                for size in sizes:
                    prefix = f'chunk-{rep}-{size}-'
                    batch = [dict(template, object={'name': prefix+str(i)}) for i in range(32)]
                    gate = threading.Barrier(2)
                    def bulk():
                        gate.wait()
                        for offset in range(0, len(batch), size):
                            send(east, 'generic/veeam', batch[offset:offset+size])
                    with ThreadPoolExecutor(1) as pool:
                        job = pool.submit(bulk)
                        start = time.monotonic()
                        gate.wait()
                        critical = zabbix(east, host=prefix+'urgent', event_id='102')
                        visible = checked(port, east, 'GET', '/alert/'+critical['id'])['alert']
                        urgent_ms = (time.monotonic()-start)*1000
                        assert visible['severity'] == 'critical' and visible['resource'] == prefix+'urgent'
                        job.result()
                    assert sql('shift', f"SELECT count(*) FROM alerts WHERE customer='east' AND resource LIKE '{prefix}%'") == '33'
                    results.append(dict(rep=rep, chunk=size, alerts=33, elapsed_ms=(time.monotonic()-start)*1000,
                                        urgent_readback_ms=urgent_ms))
            receipts = [x[0]['lastReceiveId'] for x in received]
            expected = 6 + 99*args.repetitions
            assert len(received) == len(set(receipts)) == expected and all(e[0]['customer']=='east' for e in received)
            counts = Counter(x[1] for x in received)
            assert len(counts) < expected and max(counts.values()) >= 8, "TLS connection reuse failed"
    return dict(source=source, postgres=cmd('postgres','--version'), rows=args.rows, results=results,
                notifications=expected, tls_connections=len(counts), max_notifications_per_connection=max(counts.values()),
                foreign_deliveries=0, invalid_batch_writes=0, partial_batch_writes=1, replay_duplicate_count=1,
                registered_receivers=['zabbix','generic'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    parser.add_argument('--repetitions', type=int, choices=range(1, 9), default=3)
    args = parser.parse_args()
    args.rows = 1000
    with tempfile.TemporaryDirectory(prefix='recv-') as folder:
        print(json.dumps(matrix(Path(folder), args, experiment=partial(run,args), baseline=BASELINE)))
