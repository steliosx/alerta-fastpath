"""Bounded PostgreSQL session checkout for one Flask app per worker process."""

import logging
import math
import os
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor

import psycopg2
from psycopg2 import sql
from psycopg2.extras import NamedTupleCursor

from alerta import settings
from alerta.exceptions import DatabaseUnavailable


timing_log = logging.getLogger('alerta.postgres.timing')


def _record_stage(stage, started):
    timing_log.info('postgres stage=%s duration_ms=%.3f', stage, (time.perf_counter() - started) * 1000)


class _TimedCursor(NamedTupleCursor):
    def execute(self, query, vars=None):
        started = time.perf_counter()
        try:
            return super().execute(query, vars)
        finally:
            # SQL text and parameters may contain tokens, hostnames or alert data.
            _record_stage('sql_execute', started)


def pool_settings(config):
    size = config.get('FASTPATH_POOL_SIZE', settings.FASTPATH_POOL_SIZE)
    timeout = config.get('FASTPATH_POOL_TIMEOUT', settings.FASTPATH_POOL_TIMEOUT)
    if isinstance(size, str):
        try:
            size = int(size)
        except ValueError:
            pass
    if type(size) is not int or size < 0:
        raise ValueError('FASTPATH_POOL_SIZE must be a nonnegative integer.')
    if isinstance(timeout, str):
        try:
            timeout = float(timeout)
        except ValueError:
            pass
    if type(timeout) not in (int, float) or not 0 < timeout <= threading.TIMEOUT_MAX:
        raise ValueError('FASTPATH_POOL_TIMEOUT must be a positive finite number of seconds within the timer range.')
    return size, timeout


class PostgresEngine:
    def __init__(self, uri, dbname, schema, size, timeout, *, timing=False):
        self.timing = timing
        self.cursor_factory = _TimedCursor if timing else NamedTupleCursor
        self.uri = uri
        self.dbname = dbname
        self.schema = schema
        self.history = None
        self.timeout = timeout
        self.pool = SessionPool(size, timeout, self) if size else None
        self.setup_sql = sql.SQL("SET client_encoding TO 'UTF8'; ")
        if schema:
            self.setup_sql += sql.SQL('SET search_path TO {}; ').format(sql.Identifier(schema))
        self.writer_sql = self.setup_sql + sql.SQL(
            "SELECT NOT pg_catalog.pg_is_in_recovery() AND pg_catalog.current_setting('transaction_read_only') = 'off'"
        )

    def open(self, *, timeout=None):
        options = {}
        if timeout is not None:
            options = {'connect_timeout': max(1, math.ceil(timeout)), 'target_session_attrs': 'read-write'}
        started = time.perf_counter() if self.timing else None
        try:
            conn = psycopg2.connect(dsn=self.uri, dbname=self.dbname, cursor_factory=self.cursor_factory, **options)
        finally:
            if started is not None:
                _record_stage('connect', started)
        try:
            conn.set_client_encoding('UTF8')
            self.register_types(conn)
            self.prepare(conn, writable=timeout is not None)
            return conn
        except BaseException:
            conn.close()
            raise

    def register_types(self, conn):
        if self.history is not None:
            psycopg2.extensions.register_type(self.history.typecaster, conn)
            if self.history.array_typecaster is not None:
                psycopg2.extensions.register_type(self.history.array_typecaster, conn)

    def prepare(self, conn, *, writable=True):
        # Autocommit keeps the connection idle until the application starts its transaction.
        started = time.perf_counter() if self.timing else None
        try:
            conn.autocommit = True
            with conn.cursor(cursor_factory=NamedTupleCursor) as cur:
                cur.execute(self.writer_sql if writable else self.setup_sql)
                if writable and not cur.fetchone()[0]:
                    raise DatabaseUnavailable()
            conn.autocommit = False
        finally:
            if started is not None:
                _record_stage('writer_check' if writable else 'session_setup', started)


class SessionPool:
    def __init__(self, size, timeout, engine):
        self.size = size
        self.timeout = timeout
        self.engine = engine
        # Gunicorn may preload the Flask factory. No executor or pooled connection is
        # created at startup. Never acquire an inherited lock or call libpq on a
        # parent's session after a fork, even if the parent already served traffic.
        self.workers = {}

    def worker(self):
        pid = os.getpid()
        state = self.workers.get(pid)
        if state is None:
            state = self.workers.setdefault(pid, _Worker(self.size))
        return state

    def acquire(self):
        worker = self.worker()
        deadline = time.monotonic() + self.timeout
        started = time.perf_counter() if self.engine.timing else None
        acquired = worker.slots.acquire(timeout=self.timeout)
        if started is not None:
            _record_stage('slot_wait' if acquired else 'slot_timeout', started)
        if not acquired:
            raise DatabaseUnavailable()
        try:
            future = worker.executor.submit(self._checkout, worker, deadline)
        except BaseException:
            worker.slots.release()
            raise
        try:
            return future.result(timeout=max(0, deadline - time.monotonic()))
        except TimeoutError:
            # DNS, multi-host connects and socket reads can outlast libpq's host
            # connect_timeout. The caller leaves now; the slot stays reserved
            # until the background operation finishes and its connection closes.
            future.add_done_callback(worker.discard_late_result)
            raise DatabaseUnavailable() from None
        except BaseException:
            future.add_done_callback(worker.discard_late_result)
            raise

    def _checkout(self, worker, deadline):
        try:
            conn = worker.idle.pop()
        except IndexError:
            conn = None
        if conn is not None:
            try:
                self.engine.prepare(conn)
                return conn
            except (psycopg2.Error, DatabaseUnavailable):
                conn.close()
            except BaseException:
                conn.close()
                raise

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise DatabaseUnavailable()
        try:
            return self.engine.open(timeout=remaining)
        except psycopg2.Error:
            raise DatabaseUnavailable() from None

    def release(self, conn):
        # The next borrower waits for rollback and the complete session reset.
        # Slow teardown I/O must not hold the HTTP response open.
        worker = self.worker()
        try:
            worker.executor.submit(worker.reset, self.engine, conn)
        except RuntimeError:  # executor is shutting down
            try:
                conn.close()
            finally:
                worker.slots.release()


class _Worker:
    def __init__(self, size):
        self.slots = threading.BoundedSemaphore(size)
        self.idle = deque()
        self.executor = ThreadPoolExecutor(max_workers=size, thread_name_prefix='postgres-pool')

    def discard_late_result(self, future):
        try:
            if future.exception() is None:
                future.result().close()
        finally:
            self.slots.release()

    def reset(self, engine, conn):
        started = time.perf_counter() if engine.timing else None
        try:
            if conn.closed:
                conn.close()
                return
            conn.cursor_factory = engine.cursor_factory
            conn.string_types.clear()
            conn.binary_types.clear()
            engine.register_types(conn)
            conn.rollback()
            conn.autocommit = True
            with conn.cursor(cursor_factory=NamedTupleCursor) as cur:
                cur.execute('DISCARD ALL')
            # Reset psycopg2's local transaction characteristics as well as
            # PostgreSQL's session. Keep both sides in sync if a plugin changed
            # client encoding or used set_session().
            conn.set_session(isolation_level='DEFAULT', readonly='DEFAULT', deferrable='DEFAULT', autocommit=False)
            conn.set_client_encoding('UTF8')
            conn.notices = []
            conn.notifies = []
            self.idle.append(conn)
        except Exception:
            conn.close()
        finally:
            self.slots.release()
            if started is not None:
                _record_stage('reset', started)
