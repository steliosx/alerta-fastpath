"""Exercise native pooling and both PostgreSQL promotion directions on private Unix sockets.

As a non-root user, set FASTPATH_HA_SMOKE=1 and run unittest discovery for this file.
FASTPATH_PG_BINDIR can select an installed PostgreSQL server (initdb, pg_ctl,
pg_basebackup). FASTPATH_PG_SHAREDIR optionally locates initdb's data templates.
"""

import multiprocessing
import os
import secrets
import shlex
import subprocess
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlencode


DATABASE = 'fastpath_pool_lab'
USER = 'fastpath_pool_lab'
PORT = '55439'  # Separate private socket directories, with TCP disabled.


class PgLab:
    def __init__(self, case):
        temporary = tempfile.TemporaryDirectory(prefix='fastpath-ha-', dir=os.environ.get('FASTPATH_PG_TMPDIR', '/tmp'))
        case.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.env = dict(os.environ, LC_ALL='C')
        bindir = os.environ.get('FASTPATH_PG_BINDIR')
        if not bindir:
            bindir = subprocess.check_output(['pg_config', '--bindir'], text=True).strip()
        self.bin = Path(bindir)
        self.sockets = {site: self.root / site for site in ('a', 'b')}
        for path in self.sockets.values():
            path.mkdir(mode=0o700)
        self.running = {}
        case.addCleanup(self.shutdown)
        primary = self.root / 'primary'
        args = ['initdb', '-D', primary, '--username', USER, '--encoding=UTF8',
                '--no-locale', '--auth-local=trust', '--auth-host=reject']
        if sharedir := os.environ.get('FASTPATH_PG_SHAREDIR'):
            args += ['-L', sharedir]
        self.run(*args)
        self.start('a', primary)
        with closing(self.connect('a', dbname='postgres')) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute('CREATE DATABASE fastpath_pool_lab')
        with closing(self.connect('a')) as conn, conn.cursor() as cur:
            cur.execute('CREATE SCHEMA pool_test')
            conn.commit()

    def run(self, binary, *args):
        result = subprocess.run([self.bin / binary, *args], capture_output=True, text=True,
                                timeout=45, env=self.env)
        if result.returncode:
            raise RuntimeError(f'{binary} failed ({result.returncode}): {result.stdout} {result.stderr}')

    def start(self, site, data):
        options = shlex.join(['-h', '', '-k', str(self.sockets[site]), '-p', PORT,
                              '-c', 'shared_buffers=16MB', '-c', 'max_connections=20'])
        log = self.root / f'{site}.log'
        try:
            self.run('pg_ctl', '-D', data, '-l', log, '-o', options, '-w', 'start')
        except RuntimeError as exc:
            if log.exists():
                raise RuntimeError(log.read_text()[-2000:]) from exc
            raise
        self.running[site] = data

    def stop(self, site):
        self.run('pg_ctl', '-D', self.running[site], '-m', 'fast', '-w', 'stop')
        del self.running[site]

    def shutdown(self):
        for site in list(self.running):
            self.stop(site)

    def standby(self, primary, replica):
        data = self.root / f'{replica}-from-{primary}'
        self.run('pg_basebackup', '-h', self.sockets[primary], '-p', PORT, '-U', USER,
                 '-D', data, '--write-recovery-conf', '--checkpoint=fast', '--no-password')
        self.start(replica, data)

    def connect(self, site, dbname=DATABASE):
        import psycopg2
        return psycopg2.connect(dbname=dbname, user=USER, host=str(self.sockets[site]), port=PORT,
                                connect_timeout=2)

    def query(self, site, query, args=()):
        with closing(self.connect(site)) as conn, conn.cursor() as cur:
            cur.execute(query, args)
            return cur.fetchall()

    def wait_replay(self, primary, standby):
        lsn = self.query(primary, 'SELECT pg_current_wal_flush_lsn()')[0][0]
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.query(standby, 'SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= %s', (lsn,))[0][0]:
                return
            time.sleep(0.05)
        raise AssertionError(f'{standby} did not replay {primary} through {lsn}')

    def promote(self, site):
        self.run('pg_ctl', '-D', self.running[site], '-w', 'promote')

    def set_readonly(self, site, enabled):
        data = self.running[site]
        with (data / 'postgresql.conf').open('a') as config:
            config.write(f"\ndefault_transaction_read_only = {'on' if enabled else 'off'}\n")
        self.run('pg_ctl', '-D', data, 'reload')
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.query(site, 'SHOW transaction_read_only')[0][0] == ('on' if enabled else 'off'):
                return
            time.sleep(0.05)
        raise AssertionError('PostgreSQL did not apply default_transaction_read_only')

    def uri(self):
        query = urlencode({'host': ','.join(map(str, self.sockets.values())), 'port': PORT,
                           'user': USER, 'connect_timeout': 2, 'application_name': 'fastpath_ha_pool'})
        return f'postgresql:///{DATABASE}?{query}'


def serve_peer(config, headers, pipe):
    """Keep a second worker's own pool warm across both promotions."""
    from alerta.fastpath import create_app

    with pipe:
        client = create_app(config).test_client()
        while path := pipe.recv():
            response = client.get(path, headers=headers)
            pipe.send((response.status_code, response.get_json(silent=True)))


@unittest.skipUnless(os.environ.get('FASTPATH_HA_SMOKE') == '1', 'requires private PostgreSQL cluster opt-in')
class PoolPostgresTest(unittest.TestCase):
    def setUp(self):
        from alerta.fastpath import create_app

        # PGHOSTADDR/PGSERVICE must never redirect lab clients to an ambient database.
        self.enterContext(patch.dict(os.environ, {k: v for k, v in os.environ.items() if not k.startswith('PG')},
                                     clear=True))
        self.lab = PgLab(self)
        self.config = {
            'DATABASE_URL': self.lab.uri(), 'DATABASE_NAME': DATABASE, 'DATABASE_SCHEMA': 'pool_test',
            'DATABASE_RAISE_ON_ERROR': True, 'AUTH_REQUIRED': True, 'ALLOW_READONLY': False,
            'DEBUG': False, 'SECRET_KEY': secrets.token_hex(32), 'PLUGINS': [], 'AUDIT_URL': None,
            'LOG_LEVEL': 'CRITICAL',
            'FASTPATH_POOL_SIZE': 1, 'FASTPATH_POOL_TIMEOUT': 1,
        }
        self.app = create_app(self.config)

    def test_request_teardown_and_pool_exhaustion(self):
        import psycopg2
        from alerta.app import db

        # Keep the backend pinned. The simultaneous HTTP request must finish before we release it.
        with self.app.test_request_context('/'):
            conn = db.get_db()
            with conn.cursor() as cur:
                cur.execute('SELECT pg_backend_pid(), current_schema()')
                pid, schema = cur.fetchone()
                self.assertEqual(schema, 'pool_test')
                cur.execute("SET application_name = 'previous-request'")
                cur.execute('CREATE TEMP TABLE tenant_secret (secret text)')
                cur.execute('SELECT pg_advisory_lock(834549)')
                cur.execute('CREATE ROLE plugin_role')
                cur.execute('SET ROLE plugin_role')
                conn.commit()
                conn.set_session(readonly=True, isolation_level='SERIALIZABLE')
                conn.set_client_encoding('LATIN1')
                cur.execute('SET search_path TO pg_catalog')

            statuses = []

            def try_while_full():
                statuses.append(self.app.test_client().get('/management/gtg').status_code)

            thread = threading.Thread(target=try_while_full, daemon=True)
            thread.start()
            thread.join(5)
            self.assertEqual(statuses, [503], 'pool exhaustion must fail while the first lease is held')
            with self.assertRaises(psycopg2.errors.DivisionByZero), conn.cursor() as cur:
                cur.execute('SELECT 1/0')

        with self.app.test_request_context('/'):
            conn = db.get_db()
            self.assertEqual(conn.encoding, 'UTF8')
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT pg_backend_pid(), current_schema(), current_setting('application_name') AS application,
                           to_regclass('pg_temp.tenant_secret'),
                           EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()),
                           current_user, current_setting('client_encoding') AS encoding,
                           current_setting('transaction_isolation') AS isolation,
                           current_setting('transaction_read_only') AS readonly
                """)
                reused, schema, application, temp, locked, role, encoding, isolation, readonly = cur.fetchone()
                self.assertEqual((reused, schema, temp, locked), (pid, 'pool_test', None, False))
                self.assertEqual((role, encoding, isolation, readonly), (USER, 'UTF8', 'read committed', 'off'))
                self.assertNotEqual(application, 'previous-request')

        # A dead idle connection must be detected before the next request borrows it.
        self.assertTrue(self.lab.query('a', 'SELECT pg_terminate_backend(%s, 2000)', (pid,))[0][0])
        with self.app.test_request_context('/'):
            conn = db.get_db()
            self.assertNotEqual(conn.get_backend_pid(), pid)
            with conn.cursor() as cur:
                cur.execute('CREATE TABLE must_rollback (n integer)')
            self.assertTrue(self.lab.query('a', 'SELECT pg_terminate_backend(%s, 2000)',
                                           (conn.get_backend_pid(),))[0][0])
            with self.assertRaises(psycopg2.Error):
                conn.commit()
        self.assertEqual(self.app.test_client().get('/management/gtg').status_code, 200)
        self.assertIsNone(self.lab.query('a', "SELECT to_regclass('pool_test.must_rollback')")[0][0])

    def test_cached_primary_becomes_read_only(self):
        client = self.app.test_client()
        self.assertEqual(client.get('/management/gtg').status_code, 200)
        self.lab.set_readonly('a', True)
        self.assertEqual(client.get('/management/gtg').status_code, 503)
        self.lab.set_readonly('a', False)
        self.assertEqual(client.get('/management/gtg').status_code, 200)

    def test_both_promotions_with_two_live_workers(self):
        from alerta.models.enums import Scope
        from alerta.models.key import ApiKey

        client = self.app.test_client()
        with self.app.test_request_context('/'):
            key = ApiKey(user='ha-writer', scopes=[Scope.admin]).create()
            temporary_key = ApiKey(user='ha-reader', scopes=[Scope.read_alerts]).create()
        headers = {'Authorization': f'Key {key.key}'}
        reader = {'Authorization': f'Key {temporary_key.key}'}

        def post(resource):
            return client.post('/alert', headers=headers, json={
                'resource': resource, 'environment': 'Production', 'event': 'HighLoad',
                'severity': 'major', 'service': ['Compute'],
            })

        first = post('switch-test')
        self.assertEqual(first.status_code, 201)
        alert_id = first.get_json()['alert']['id']
        self.assertEqual(client.get(f'/alert/{alert_id}', headers=reader).status_code, 200)
        context = multiprocessing.get_context('spawn')
        local, remote = context.Pipe()
        peer = context.Process(target=serve_peer, args=(self.config, headers, remote))
        peer.start()
        remote.close()

        def stop_peer():
            try:
                if peer.is_alive():
                    local.send(None)
                peer.join(5)
            finally:
                local.close()
                if peer.is_alive():
                    peer.terminate()
                    peer.join(5)
                peer.close()
        self.addCleanup(stop_peer)

        def read_from_peer():
            local.send(f'/alert/{alert_id}')
            self.assertTrue(local.poll(10), 'second worker did not answer')
            return local.recv()

        self.assertEqual(read_from_peer()[0], 200)
        for count, (old, new) in enumerate((('a', 'b'), ('b', 'a')), start=1):
            with self.subTest(old=old, new=new):
                self.lab.standby(old, new)
                # Force both workers to open new sessions. On the return leg the first
                # DSN host is already reachable as a read-only standby.
                killed = self.lab.query(old, """SELECT pg_terminate_backend(pid, 2000)
                    FROM pg_stat_activity WHERE application_name = 'fastpath_ha_pool'""")
                self.assertEqual(killed, [(True,), (True,)])
                self.assertEqual(read_from_peer()[0], 200)
                # These writes occur after the base backup, so the standby must replay their WAL.
                self.assertEqual(post('switch-test').status_code, 201)
                if count == 1:
                    self.assertEqual(client.delete(f'/key/{temporary_key.key}', headers=headers).status_code, 200)
                self.lab.wait_replay(old, new)
                self.assertEqual(self.lab.query(new, 'SELECT id, duplicate_count FROM pool_test.alerts'),
                                 [(alert_id, 2 * count - 1)])
                self.lab.stop(old)
                self.assertEqual(client.get('/management/gtg').status_code, 503)
                self.assertEqual(read_from_peer()[0], 503)
                self.assertEqual(post('outage-write').status_code, 503)
                self.lab.promote(new)
                self.assertFalse(self.lab.query(new, 'SELECT pg_is_in_recovery()')[0][0])
                self.assertEqual(client.get('/management/gtg').status_code, 200)
                self.assertEqual(client.get(f'/alert/{alert_id}', headers=reader).status_code, 401)
                repeated = post('switch-test')
                self.assertEqual(repeated.status_code, 201)
                self.assertEqual(repeated.get_json()['alert']['id'], alert_id)
                status, body = read_from_peer()
                self.assertEqual(status, 200)
                self.assertEqual((body['alert']['id'], body['alert']['duplicateCount']), (alert_id, 2 * count))
                self.assertEqual(self.lab.query(new, 'SELECT id, duplicate_count FROM pool_test.alerts'),
                                 [(alert_id, 2 * count)])
