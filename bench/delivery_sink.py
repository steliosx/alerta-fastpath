"""Private, persistent HTTPS receiver for the concurrent notification benchmark."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import secrets
import socket
import sqlite3
import ssl
import subprocess
from threading import Lock, Thread
import time


class Ledger:
    def __init__(self, path, delay):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.execute("""CREATE TABLE effects(
            customer TEXT, receipt TEXT, payload TEXT, at_s REAL, calls INTEGER,
            PRIMARY KEY(customer, receipt))""")
        self.lock = Lock()
        self.delay = delay
        self.zero = None
        self.outage = None
        self.drop_resource = None
        self.reject_receipt = None
        self.reject_until = 0.0
        self.refusals = 0
        self.disconnected = 0

    def record(self, body):
        time.sleep(self.delay)
        now = time.monotonic()
        with self.lock:
            blocked = body['lastReceiveId'] == self.reject_receipt and now < self.reject_until
            if blocked or (self.outage and self.outage[0] <= now - self.zero < self.outage[1]):
                self.refusals += 1
                return 503
            data = json.dumps(body, sort_keys=True, separators=(',', ':'))
            with self.conn:
                cur = self.conn.execute("""INSERT INTO effects VALUES (?, ?, ?, ?, 1)
                    ON CONFLICT(customer,receipt) DO UPDATE SET calls=calls+1
                    WHERE payload=excluded.payload""",
                    (body['customer'], body['lastReceiveId'], data, now))
                if cur.rowcount != 1:
                    return 409
            if self.drop_resource == body['resource'] and self.disconnected == 0:
                self.disconnected += 1
                return 0
            return 204

    def effect_count(self):
        with self.lock:
            return self.conn.execute('SELECT count(*) FROM effects').fetchone()[0]

    def snapshot(self):
        with self.lock:
            return [(json.loads(p), at, n) for p, at, n in
                    self.conn.execute('SELECT payload,at_s,calls FROM effects ORDER BY receipt')]


@contextmanager
def sink(directory, delay):
    directory = Path(directory)
    cert, key = directory / 'sink-ca.pem', directory / 'sink-key.pem'
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-noenc', '-days', '1',
                    '-subj', '/CN=Fastpath private fixture', '-addext', 'subjectAltName=IP:127.0.0.1',
                    '-keyout', str(key), '-out', str(cert)], check=True, capture_output=True)
    token = secrets.token_hex(20)
    ledger = Ledger(directory / 'effects.sqlite', delay)

    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        disable_nagle_algorithm = True

        def do_POST(self):
            if self.path != '/notify' or self.headers.get('Authorization') != 'Bearer ' + token:
                self.send_error(403)
                return
            size = int(self.headers['Content-Length'])
            if not 0 < size <= 32768:
                self.send_error(400)
                return
            payload = json.loads(self.rfile.read(size))
            code = ledger.record(payload) if payload.get('customer') == 'east' else 403
            if code == 0:
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            self.send_response(code)
            self.send_header('Content-Length', '0')
            self.end_headers()

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as httpd:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        httpd.socket = context.wrap_socket(httpd.socket, server_side=True)
        thread = Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        try:
            yield dict(url=f'https://127.0.0.1:{httpd.server_port}/notify', bearer=token,
                       ca_bundle=str(cert)), ledger
        finally:
            httpd.shutdown()
            thread.join()
            ledger.conn.close()
