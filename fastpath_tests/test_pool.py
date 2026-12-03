import os
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
from unittest.mock import MagicMock, Mock, patch

import psycopg2
from flask import Flask, g

from alerta.app import db
from alerta.database.backends.postgres.base import Backend
from alerta.database.backends.postgres.pool import PostgresEngine, pool_settings
from alerta.exceptions import DatabaseUnavailable
from alerta.fastpath import create_app


def fake_connection():
    conn = MagicMock()
    conn.closed = 0
    conn.cursor.return_value.__enter__.return_value.fetchone.return_value = (True,)
    return conn


class PoolTest(unittest.TestCase):
    def engine(self, timeout=0.3, size=1):
        engine = PostgresEngine('postgresql:///pool_test', None, 'public', size, timeout)
        self.addCleanup(lambda: engine.pool.worker().executor.shutdown(wait=True))
        return engine

    def app(self, **options):
        return create_app({
            'DATABASE_URL': 'postgresql:///pool_test', 'DATABASE_RAISE_ON_ERROR': True,
            'AUTH_REQUIRED': True, 'ALLOW_READONLY': False, 'DEBUG': False,
            'SECRET_KEY': 'unit-tests-only-not-for-deployment', 'PLUGINS': [],
            'FASTPATH_POOL_SIZE': 1, 'FASTPATH_POOL_TIMEOUT': 0.05, **options,
        })

    def test_config_is_opt_in_accepts_environment_and_rejects_invalid_values(self):
        from alerta.utils.config import Config

        with patch.dict(os.environ, clear=True):
            self.assertEqual(pool_settings(Config.get_user_config()), (0, 2.0))
        with patch.dict(os.environ, FASTPATH_POOL_SIZE='3', FASTPATH_POOL_TIMEOUT='.25'):
            self.assertEqual(pool_settings(Config.get_user_config()), (3, 0.25))
        for key, bad in [('FASTPATH_POOL_SIZE', [True, -1, 2.5, 'invalid']),
                         ('FASTPATH_POOL_TIMEOUT', [False, 0, -1, 'nan', 'inf', 10 ** 400, 'invalid'])]:
            for value in bad:
                with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, key):
                    pool_settings({'FASTPATH_POOL_SIZE': 1, 'FASTPATH_POOL_TIMEOUT': 2, key: value})

    def test_slow_connect_times_out_and_keeps_capacity_reserved_until_closed(self):
        engine = self.engine(timeout=0.05)
        resume = threading.Event()
        finished = threading.Event()
        late, healthy = fake_connection(), fake_connection()
        late.close.side_effect = finished.set

        def slow_connect(**options):
            resume.wait(timeout=3)
            return late

        with patch.object(engine, 'open', side_effect=slow_connect) as connect:
            try:
                start = time.monotonic()
                with self.assertRaises(DatabaseUnavailable):
                    engine.pool.acquire()
                self.assertLess(time.monotonic() - start, 0.7)
                with self.assertRaises(DatabaseUnavailable):
                    engine.pool.acquire()
                self.assertEqual(connect.call_count, 1)
            finally:
                resume.set()
            self.assertTrue(finished.wait(1))
        with patch.object(engine, 'open', return_value=healthy):
            self.assertIs(engine.pool.acquire(), healthy)
            engine.pool.release(healthy)

    def test_simultaneous_app_threads_get_exclusive_bounded_leases(self):
        engine = self.engine(timeout=0.1, size=2)
        held = Queue()
        release = threading.Event()

        def borrow():
            conn = engine.pool.acquire()
            try:
                held.put(conn)
                release.wait(timeout=2)
            finally:
                engine.pool.release(conn)

        with patch.object(engine, 'open', side_effect=lambda **kw: fake_connection()) as connect:
            with ThreadPoolExecutor(max_workers=2) as requests:
                futures = [requests.submit(borrow) for _ in range(2)]
                try:
                    a, b = held.get(timeout=1), held.get(timeout=1)
                    self.assertIsNot(a, b)
                    with self.assertRaises(DatabaseUnavailable):
                        engine.pool.acquire()
                finally:
                    release.set()
                for future in futures:
                    future.result()
            conn = engine.pool.acquire()
            self.assertIn(conn, (a, b))
            engine.pool.release(conn)
            self.assertEqual(connect.call_count, 2)

    def test_idle_checkout_and_cleanup_failures_evict_connection(self):
        engine = self.engine()
        demoted, broken, healthy = fake_connection(), fake_connection(), fake_connection()
        demoted.cursor.return_value.__enter__.return_value.fetchone.return_value = (False,)
        broken.rollback.side_effect = psycopg2.InterfaceError('socket closed')
        with patch.object(engine, 'open', side_effect=[demoted, broken, healthy]) as connect:
            first = engine.pool.acquire()
            engine.pool.release(first)
            self.assertIs(engine.pool.acquire(), broken)
            demoted.close.assert_called_once_with()
            engine.pool.release(broken)
            self.assertIs(engine.pool.acquire(), healthy)
            broken.close.assert_called_once_with()
            self.assertEqual(connect.call_count, 3)
            engine.pool.release(healthy)

    def test_startup_connection_closed_on_success_and_schema_or_type_failure(self):
        for stage in ('success', 'schema', 'types'):
            with self.subTest(stage=stage):
                conn = fake_connection()
                cur = conn.cursor.return_value.__enter__.return_value
                if stage == 'schema':
                    cur.execute.side_effect = [None, RuntimeError('startup failure')]
                with patch('psycopg2.connect', return_value=conn), patch(
                    'alerta.database.backends.postgres.base.register_composite',
                    side_effect=RuntimeError('startup failure') if stage == 'types' else None,
                ):
                    if stage == 'success':
                        app = self.app()
                        self.assertFalse(app.extensions['alerta.postgres'].pool.workers)
                    else:
                        with self.assertRaisesRegex(RuntimeError, 'startup failure'):
                            self.app()
                conn.close.assert_called_once_with()

    def test_app_context_uses_its_own_database_schema_and_history_caster(self):
        for size in (0, 1):
            with self.subTest(size=size):
                conns = [fake_connection() for _ in range(4)]
                casters = [Mock(), Mock()]
                with patch('psycopg2.connect', side_effect=conns) as connect, patch(
                    'alerta.database.backends.postgres.base.register_composite', side_effect=casters
                ) as register, patch('psycopg2.extensions.register_type') as register_type:
                    a = self.app(FASTPATH_POOL_SIZE=size, DATABASE_URL='postgresql:///alpha', DATABASE_SCHEMA='west')
                    b = self.app(FASTPATH_POOL_SIZE=size, DATABASE_URL='postgresql:///beta', DATABASE_SCHEMA='east')
                    self.assertEqual([c.args[0] for c in register.call_args_list], ['west.history', 'east.history'])
                    with a.app_context():
                        self.assertIs(db.get_db(), conns[2])
                        with b.app_context():
                            self.assertIs(db.get_db(), conns[3])
                        self.assertIs(db.get_db(), conns[2])
                    for i, app in enumerate((a, b)):
                        worker_pool = app.extensions['alerta.postgres'].pool
                        if worker_pool:
                            worker_pool.worker().executor.shutdown(wait=True)
                        register_type.assert_any_call(casters[i].array_typecaster, conns[i + 2])
                    self.assertEqual([c.kwargs['dsn'] for c in connect.call_args_list],
                                     ['postgresql:///alpha', 'postgresql:///beta'] * 2)
                    for call in connect.call_args_list:
                        if size:
                            self.assertEqual(call.kwargs['target_session_attrs'], 'read-write')
                            self.assertGreater(call.kwargs['connect_timeout'], 0)
                        else:
                            self.assertNotIn('target_session_attrs', call.kwargs)

    def test_filtered_queue_admission_preserves_the_site_multi_customer_hook(self):
        observed = []

        class SiteBackend(Backend):
            @staticmethod
            def _has_customer_queue_index(conn):
                observed.append(conn)
                return True

        app = Flask('alerta')
        app.config.update(FASTPATH_MULTI_CUSTOMER_QUEUE=True, FASTPATH_FILTERED_QUEUE_FIELDS=('status', 'severity'))
        conn = fake_connection()
        cursor = conn.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [(False,), (True,)]
        with patch('psycopg2.connect', return_value=conn), patch(
            'alerta.database.backends.postgres.base.register_composite', return_value=None
        ):
            SiteBackend().create_engine(app, 'postgresql:///site')

        self.assertEqual(observed, [conn])
        self.assertIs(app.extensions['fastpath.multi_customer_queue'], True)
        self.assertEqual(app.extensions['fastpath.filtered_queue_fields'], frozenset({'severity'}))
        probes = [call.args[1] for call in cursor.execute.call_args_list if len(call.args) == 2]
        self.assertEqual(probes, [
            {'keys': ['customer', field, 'last_receive_time', 'id'], 'n': 4, 'filtered': True}
            for field in ('status', 'severity')
        ])

    def test_context_free_direct_calls_require_an_unambiguous_destination(self):
        backend = Backend()
        first = Flask('alerta')
        second = Flask('alerta')
        with patch('psycopg2.connect', side_effect=lambda **kw: fake_connection()) as connect, patch(
            'alerta.database.backends.postgres.base.register_composite', return_value=None
        ):
            backend.create_engine(first, 'postgresql:///first')
            backend.connect().close()
            self.assertEqual(connect.call_args.kwargs['dsn'], 'postgresql:///first')
            backend.create_engine(second, 'postgresql:///second')
            calls = connect.call_count
            with self.assertRaisesRegex(RuntimeError, 'application context'):
                backend.destroy()
            self.assertEqual(connect.call_count, calls)
            with first.app_context():
                backend.connect().close()
            self.assertEqual(connect.call_args.kwargs['dsn'], 'postgresql:///first')

    def test_exhaustion_returns_503_and_failed_commit_is_never_replayed(self):
        with patch('psycopg2.connect', return_value=fake_connection()), patch(
            'alerta.database.backends.postgres.base.register_composite', return_value=None
        ):
            app = self.app()
        pool = app.extensions['alerta.postgres'].pool
        self.addCleanup(lambda: pool.worker().executor.shutdown(wait=True))
        conn = fake_connection()
        conn.commit.side_effect = psycopg2.OperationalError('unknown commit outcome')
        with patch.object(pool.engine, 'open', return_value=conn) as connect:
            with app.app_context():
                self.assertIs(db.get_db(), conn)
                # A separate app context represents a concurrent HTTP request.
                with app.app_context():
                    response = app.test_client().get('/alerts', headers={'Authorization': 'Key example'})
                    self.assertEqual(response.status_code, 503)
                    self.assertEqual(response.json['code'], 503)
                    self.assertEqual(response.headers['Cache-Control'], 'private, no-store')
                with self.assertRaisesRegex(psycopg2.OperationalError, 'unknown commit'):
                    db._insert('INSERT INTO synthetic VALUES (%s)', ('only once',))
                conn.commit.assert_called_once_with()
                self.assertEqual(conn.cursor.return_value.execute.call_count, 1)
                self.assertIs(g.db, conn)
            connect.assert_called_once()

    def test_child_worker_state_is_independent_of_parent_capacity_and_sockets(self):
        engine = self.engine()
        parent_conn, child_conn = fake_connection(), fake_connection()
        with patch.object(engine, 'open', side_effect=[parent_conn, child_conn]):
            parent = engine.pool.worker()
            self.assertIs(engine.pool.acquire(), parent_conn)
            with patch('alerta.database.backends.postgres.pool.os.getpid', return_value=os.getpid() + 1):
                child = engine.pool.worker()
                self.assertIsNot(child, parent)
                self.assertIs(engine.pool.acquire(), child_conn)
                engine.pool.release(child_conn)
                child.executor.shutdown(wait=True)
            parent_conn.close.assert_not_called()
            engine.pool.release(parent_conn)
