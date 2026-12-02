"""Authenticated same-alert concurrency and post-hook persistence on a private PostgreSQL cluster.

FASTPATH_STORM_SMOKE=1 enables these tests. FASTPATH_PG_BINDIR selects a server,
FASTPATH_PG_SHAREDIR optionally points to its initdb templates, and FASTPATH_PG_TMPDIR
can select a short disk-backed temporary path for the disposable database.
"""
import os
import secrets
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

if __package__:
    from .test_pool_postgres import DATABASE, PgLab
else:
    from test_pool_postgres import DATABASE, PgLab


@unittest.skipUnless(os.environ.get('FASTPATH_STORM_SMOKE') == '1', 'requires private PostgreSQL storm opt-in')
class IngestStormTest(unittest.TestCase):
    def setUp(self):
        from alerta.fastpath import create_app
        from alerta.models.key import ApiKey

        self.enterContext(patch.dict(os.environ, {k: v for k, v in os.environ.items()
                                                 if not k.startswith('PG')}, clear=True))
        self.lab = PgLab(self)
        self.app = create_app({
            'DATABASE_URL': self.lab.uri(), 'DATABASE_NAME': DATABASE, 'DATABASE_SCHEMA': 'pool_test',
            'DATABASE_RAISE_ON_ERROR': True, 'AUTH_REQUIRED': True, 'ALLOW_READONLY': False,
            'DEBUG': False, 'SECRET_KEY': secrets.token_hex(32), 'PLUGINS': [], 'AUDIT_URL': None,
            'LOG_LEVEL': 'CRITICAL', 'FASTPATH_POOL_SIZE': 8, 'FASTPATH_POOL_TIMEOUT': 3,
        })
        with self.app.test_request_context('/'):
            self.key = ApiKey(user='storm-operator', scopes=['admin']).create().key
        self.payload = {'resource': 'node-storm', 'event': 'DiskHigh', 'severity': 'major',
                        'environment': 'Production', 'service': ['Monitoring']}

    def request(self, verb, path, **kwargs):
        reply = self.app.test_client().open(path, method=verb, headers={'Authorization': 'Key ' + self.key}, **kwargs)
        self.assertLess(reply.status_code, 300, reply.get_json())
        return reply.get_json()

    def send(self, **fields):
        return self.request('POST', '/alert', json={**self.payload, **fields})['alert']

    def test_duplicate_storm_and_operator_ack(self):
        from alerta.app import db
        from alerta.models.alert import Alert

        first = self.send()
        path = '/alert/' + first['id']
        read_history = threading.Event()
        allow_write = threading.Event()
        ack_update = threading.Event()
        original_history = Alert._get_hist_info
        original_set_alert = db.set_alert

        def snapshot(alert, *args, **kwargs):
            snapshot = original_history(alert, *args, **kwargs)
            if not read_history.is_set():
                read_history.set()
                self.assertTrue(allow_write.wait(6))
            return snapshot

        def start_ack(*args, **kwargs):
            ack_update.set()
            return original_set_alert(*args, **kwargs)

        with ThreadPoolExecutor(max_workers=8) as workers:
            with patch.object(Alert, '_get_hist_info', snapshot), patch.object(db, 'set_alert', start_ack):
                duplicate = workers.submit(self.send)
                try:
                    self.assertTrue(read_history.wait(6))
                    ack = workers.submit(self.request, 'PUT', path + '/status', json={'status': 'ack', 'text': 'Operator ACK'})
                    self.assertTrue(ack_update.wait(6))
                    # Prove the ack is queued behind the duplicate which has already
                    # read history. Avoid a sleep that only guesses at overlap.
                    deadline = time.monotonic() + 3
                    while not self.lab.query('a', """SELECT EXISTS (
                        SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
                        AND wait_event_type='Lock' AND query ILIKE '%%UPDATE alerts%%SET severity=%%'
                    )""")[0][0]:
                        if time.monotonic() >= deadline:
                            self.fail('operator did not wait on the matching alert row')
                        time.sleep(0.02)
                finally:
                    allow_write.set()
                self.assertEqual(duplicate.result(timeout=6)['duplicateCount'], 1)
                ack.result(timeout=6)
            repeats = 96
            rows = list(workers.map(lambda n: self.send(), range(repeats)))

        self.assertEqual({r['id'] for r in rows}, {first['id']})
        self.assertEqual(sorted(r['duplicateCount'] for r in rows), list(range(2, repeats + 2)))
        self.assertEqual({r['status'] for r in rows}, {'ack'})
        final = self.request('GET', path)['alert']
        self.assertEqual((final['duplicateCount'], final['status']), (repeats + 1, 'ack'))
        self.assertEqual(sum(h['text'] == 'Operator ACK' for h in final['history']), 1)
        self.assertEqual(self.lab.query('a', 'SELECT count(*), sum(duplicate_count) FROM pool_test.alerts'),
                         [(1, repeats + 1)])

    def test_recovery_keeps_row_locked_after_status_hooks(self):
        from psycopg2.errors import LockNotAvailable
        from alerta.app import db, plugins

        first = self.send()
        before_update = threading.Event()
        release = threading.Event()
        original = db.correlate_alert

        def paused(alert, history):
            before_update.set()
            self.assertTrue(release.wait(6))
            return original(alert, history)

        class Hook:
            name = 'site-recovery'

            def pre_receive(self, alert, **kwargs):
                return alert

            def status_change(self, alert, status, text, **kwargs):
                alert.tags.append('recovery-seen')
                return alert, status, text

            def post_receive(self, alert, **kwargs):
                return None

        with ThreadPoolExecutor(1) as workers, patch.object(db, 'correlate_alert', paused), patch.object(
                plugins, 'routing', return_value=([Hook()], {})):
            done = workers.submit(self.send, severity='normal')
            try:
                self.assertTrue(before_update.wait(6))
                with self.assertRaises(LockNotAvailable):
                    self.lab.query('a', 'SELECT id FROM pool_test.alerts WHERE id=%s FOR UPDATE NOWAIT', (first['id'],))
            finally:
                release.set()
            closed = done.result(timeout=6)
        self.assertEqual((closed['id'], closed['status']), (first['id'], 'closed'))
        self.assertIn('recovery-seen', closed['tags'])

    def test_overlapping_first_receipts_create_one_alert(self):
        from alerta.app import db

        first, second, release = threading.Event(), threading.Event(), threading.Event()
        original = db._fetchone
        lock = threading.Lock()
        entrants = 0

        def wait_on_cold_key(query, params):
            nonlocal entrants
            if 'pg_advisory_xact_lock' not in query:
                return original(query, params)
            with lock:
                entrants += 1
                position = entrants
            if position == 1:
                result = original(query, params)
                first.set()
                self.assertTrue(release.wait(6))
                return result
            second.set()
            return original(query, params)

        with ThreadPoolExecutor(max_workers=4) as workers, patch.object(db, '_fetchone', wait_on_cold_key):
            one = workers.submit(self.send)
            try:
                self.assertTrue(first.wait(6))
                others = [workers.submit(self.send) for _ in range(3)]
                self.assertTrue(second.wait(6))
            finally:
                release.set()
            rows = [one.result(timeout=8)] + [f.result(timeout=8) for f in others]
        self.assertEqual(len({row['id'] for row in rows}), 1)
        self.assertEqual(sorted(row['duplicateCount'] for row in rows), [0, 1, 2, 3])

    def test_post_hook_delta_after_operator_edit(self):
        from alerta.app import plugins

        entered, edited = threading.Event(), threading.Event()

        class SiteHook:
            name = 'site-hook'

            def pre_receive(self, alert, **kwargs):
                return alert

            def post_receive(self, alert, **kwargs):
                alert.tags.remove('remove')
                alert.tags.append('added')
                alert.attributes['nested']['deep'] = True  # distinguish true from 1
                del alert.attributes['old']
                alert.attributes['discard'] = None
                entered.set()
                if not edited.wait(6):
                    raise RuntimeError('concurrent edit did not finish')
                return alert

        first = self.send(tags=['keep', 'remove'], attributes={'nested': {'deep': 1}, 'old': 'value'})
        with ThreadPoolExecutor(max_workers=1) as workers, patch.object(plugins, 'routing', return_value=([SiteHook()], {})):
            task = workers.submit(self.send)
            try:
                self.assertTrue(entered.wait(6))
                path = '/alert/' + first['id']
                self.request('PUT', path + '/tag', json={'tags': ['from-desk']})
                self.request('PUT', path + '/attributes', json={'attributes': {'from-desk': 'keep'}})
            finally:
                edited.set()
            response = task.result(timeout=6)
        for row in [response, self.request('GET', '/alert/' + first['id'])['alert']]:
            self.assertEqual(set(row['tags']), {'keep', 'added', 'from-desk'})
            self.assertEqual(set(row['attributes']), {'nested', 'from-desk'})
            self.assertIs(row['attributes']['nested']['deep'], True)
            self.assertEqual(row['attributes']['from-desk'], 'keep')
