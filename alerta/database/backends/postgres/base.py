import logging
import os
import re
import time
from collections import namedtuple
from contextlib import closing, contextmanager
from contextvars import ContextVar
from datetime import datetime
from weakref import WeakValueDictionary

import psycopg2
from flask import current_app, g, has_app_context, has_request_context, request
from psycopg2.extensions import TRANSACTION_STATUS_IDLE, AsIs, adapt, register_adapter
from psycopg2.extras import Json, register_composite

from alerta.app import alarm_model
from alerta.database.base import Database, IngestMatch
from alerta.exceptions import DatabaseUnavailable, NoCustomerMatch
from alerta.models.enums import ADMIN_SCOPES
from alerta.models.heartbeat import HeartbeatStatus
from alerta.utils.format import DateTime
from alerta.utils.response import absolute_url

from .history_page import configure_indexed_history, indexed_page
from .pool import PostgresEngine, pool_settings
from .receipt_detail import FULL_ID, find_receipt
from .utils import Alerts, Query

# Status hooks triggered during intake share the locked alert transaction.
_ingest_hook_connection = ContextVar('ingest_hook_connection', default=None)
_desk_ack_connection = ContextVar('desk_ack_connection', default=None)

MAX_RETRIES = 5
CANONICAL_UUID = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')


class HistoryAdapter:
    def __init__(self, history):
        self.history = history
        self.conn = None

    def prepare(self, conn):
        self.conn = conn

    def getquoted(self):
        def quoted(o):
            a = adapt(o)
            if hasattr(a, 'prepare'):
                a.prepare(self.conn)
            return a.getquoted().decode('utf-8')

        return '({}, {}, {}, {}, {}, {}, {}, {}::timestamp, {}, {})::history'.format(
            quoted(self.history.id),
            quoted(self.history.event),
            quoted(self.history.severity),
            quoted(self.history.status),
            quoted(self.history.value),
            quoted(self.history.text),
            quoted(self.history.change_type),
            quoted(self.history.update_time),
            quoted(self.history.user),
            quoted(self.history.timeout)
        )

    def __str__(self):
        return str(self.getquoted())


Record = namedtuple('Record', [
    'id', 'resource', 'event', 'environment', 'severity', 'status', 'service',
    'group', 'value', 'text', 'tags', 'attributes', 'origin', 'update_time',
    'user', 'timeout', 'type', 'customer'
])


class Backend(Database):

    def create_engine(self, app, uri, dbname=None, schema='public', raise_on_error=True):
        size, timeout = pool_settings(app.config)
        engine = PostgresEngine(uri, dbname, schema, size, timeout, timing=app.config.get('FASTPATH_POOL_TIMING') is True)
        app.extensions['alerta.postgres'] = engine
        # Schema setup gets a private, short-lived connection even with Gunicorn
        # preload. Do not leave a socket in a worker pool in the parent.
        with closing(self._connect_direct(engine)) as conn:
            with app.open_resource('sql/schema.sql') as f, conn.cursor() as cur:
                try:
                    cur.execute(f.read())
                    if 'operator_ack' in app.blueprints:
                        with app.open_resource('sql/desk_ack.sql') as ack_schema:
                            cur.execute(ack_schema.read())
                    conn.commit()
                except Exception as e:
                    if raise_on_error:
                        raise
                    conn.rollback()
                    app.logger.warning(e)

            if app.config.get('FASTPATH_MULTI_CUSTOMER_QUEUE') is True:
                app.extensions['fastpath.multi_customer_queue'] = self._has_customer_queue_index(conn)
            fields = app.config.get('FASTPATH_FILTERED_QUEUE_FIELDS')
            if isinstance(fields, (list, tuple)) and fields:
                app.extensions['fastpath.filtered_queue_fields'] = frozenset(
                    name for name in ('status', 'severity')
                    if name in fields and Backend._has_queue_ordering_index(conn, field=name)
                )
            configure_indexed_history(app, conn)
            engine.history = register_composite(schema + '.history' if schema else 'history', conn)
        register_adapter(dict, Json)
        register_adapter(datetime, self._adapt_datetime)
        from alerta.models.alert import History
        register_adapter(History, HistoryAdapter)
        applications = self.__dict__.setdefault('_postgres_apps', WeakValueDictionary())
        applications[id(app)] = app

    @staticmethod
    def _has_customer_queue_index(conn):
        # Existing site backends may override this one-argument check.
        return Backend._has_queue_ordering_index(conn, field=None)

    @staticmethod
    def _has_queue_ordering_index(conn, *, field):
        # Equality keys precede the two ordered keys. A forward scan or a
        # backward scan can supply the order if both trailing options agree.
        keys = ['customer', 'last_receive_time', 'id']
        if field is not None:
            keys.insert(1, field)
        with conn.cursor() as cur:
            cur.execute("""
                SELECT EXISTS (
                    SELECT FROM pg_catalog.pg_index i
                    JOIN pg_catalog.pg_class idx ON idx.oid=i.indexrelid
                    JOIN pg_catalog.pg_am am ON am.oid=idx.relam
                    JOIN pg_catalog.pg_class tab ON tab.oid=i.indrelid
                    JOIN pg_catalog.pg_attribute k ON k.attrelid=tab.oid AND k.attname='id'
                    WHERE i.indrelid='alerts'::regclass AND am.amname='btree' AND tab.relkind='r'
                      AND NOT tab.relhassubclass
                      AND EXISTS (SELECT FROM pg_catalog.pg_index pk WHERE pk.indrelid=tab.oid
                                  AND pk.indisprimary AND pk.indisvalid AND pk.indimmediate
                                  AND pk.indnkeyatts=1 AND pk.indkey[0]=k.attnum)
                      AND i.indisready AND i.indisvalid AND i.indpred IS NULL AND i.indnkeyatts>=%(n)s
                      AND i.indoption[%(n)s-2]=i.indoption[%(n)s-1]
                      AND ARRAY(
                          SELECT a.attname::text
                          FROM pg_catalog.generate_series(0,%(n)s-1) AS keypos(pos)
                          JOIN pg_catalog.pg_attribute a ON a.attrelid=tab.oid AND a.attnum=i.indkey[pos]
                          JOIN pg_catalog.pg_opclass op ON op.oid=i.indclass[pos] AND op.opcdefault
                          WHERE i.indcollation[pos]=a.attcollation
                            AND (NOT %(filtered)s OR (op.opcintype=a.atttypid
                                 AND op.opcnamespace='pg_catalog'::regnamespace))
                          ORDER BY pos
                      )=%(keys)s::text[]
                )
            """, {'keys': keys, 'n': len(keys), 'filtered': field is not None})
            return cur.fetchone()[0]

    @staticmethod
    def _connect_direct(engine):
        if engine.pool is not None:
            return engine.open(timeout=engine.timeout)
        for retry in range(MAX_RETRIES + 1):
            try:
                return engine.open()
            except psycopg2.OperationalError as exc:
                logger = logging.getLogger('alerta.database')
                logger.error('Database connection error: %s', exc)
                if retry == MAX_RETRIES:
                    break
                backoff = 2 ** (retry + 1)
                logger.info('Retry attempt %d/%d (wait=%ds)...', retry + 1, MAX_RETRIES, backoff)
                time.sleep(backoff)
        raise RuntimeError(f'Database connect error. Failed to connect after {MAX_RETRIES} retries.')

    def connect(self):
        # Explicit callers own their connection and may call conn.close().
        if has_app_context():
            return self._connect_direct(current_app.extensions['alerta.postgres'])
        # Legacy tools and test teardowns call connect()/destroy() without a
        # Flask context. Only select a destination if all live apps agree.
        apps = [app for ref in self._postgres_apps.valuerefs() if (app := ref()) is not None]
        engines = [app.extensions['alerta.postgres'] for app in apps]
        if len({(e.uri, e.dbname, e.schema) for e in engines}) != 1:
            raise RuntimeError('Use a Flask application context to select the PostgreSQL database.')
        return self._connect_direct(engines[0])

    def get_db(self):
        engine = current_app.extensions['alerta.postgres']
        pid = os.getpid()
        if g.get('db_pid') != pid:
            g.pop('db', None)
            g.pop('db_unavailable', None)
            g.db_pid = pid
        if 'db' not in g:
            if g.get('db_unavailable'):
                raise DatabaseUnavailable()
            try:
                g.db = engine.pool.acquire() if engine.pool else self.connect()
            except DatabaseUnavailable:
                # Legacy views sometimes wrap database exceptions. Retain the
                # availability failure through their API-error handler.
                g.db_unavailable = True
                raise
        return g.db

    def teardown_db(self, exc):
        conn = g.pop('db', None)
        if conn is not None and g.get('db_pid') == os.getpid():
            pool = current_app.extensions['alerta.postgres'].pool
            if pool is None:
                conn.close()
            else:
                pool.release(conn)

    def rollback_bulk_item(self):
        # Keep the current process's lease. Ordinary task teardown returns it
        # to the pool (or closes it) even when recovery itself fails.
        conn = g.get('db')
        if conn is None or g.get('db_pid') != os.getpid() or conn.closed:
            raise DatabaseUnavailable() from None
        try:
            conn.rollback()
        except psycopg2.Error:
            raise DatabaseUnavailable() from None

    @staticmethod
    def _adapt_datetime(dt):
        return AsIs(f'{adapt(DateTime.iso8601(dt))}')

    @property
    def name(self):
        cursor = self.get_db().cursor()
        cursor.execute('SELECT current_database()')
        return cursor.fetchone()[0]

    @property
    def version(self):
        cursor = self.get_db().cursor()
        cursor.execute('SHOW server_version')
        return cursor.fetchone()[0]

    @property
    def is_alive(self):
        cursor = self.get_db().cursor()
        cursor.execute('SELECT true')
        return cursor.fetchone()

    def close(self, db):
        db.close()

    def destroy(self):
        with closing(self.connect()) as conn, conn.cursor() as cursor:
            for table in ['alerts', 'blackouts', 'customers', 'groups', 'heartbeats', 'keys', 'metrics', 'perms', 'users']:
                cursor.execute(f'DROP TABLE IF EXISTS {table}')
            conn.commit()

    # ALERTS

    def match_for_ingest(self, alert):
        cls = type(self)
        if (cls.is_duplicate is not Backend.is_duplicate or cls.is_correlated is not Backend.is_correlated
                or cls.get_severity is not Backend.get_severity):
            return NotImplemented
        # A duplicate wins over a correlated alert. Lock the selected alert before
        # reading its transition history so a concurrent operator's committed
        # acknowledgement is visible to the next ordinary duplicate.
        customer = 'customer=%(customer)s' if alert.customer else 'customer IS NULL'
        query = f"""
            SELECT id, severity, (event=%(event)s AND severity=%(severity)s) AS duplicate
              FROM alerts
             WHERE environment=%(environment)s AND resource=%(resource)s AND {customer}
               AND ((event=%(event)s AND severity IS NOT NULL)
                    OR (event!=%(event)s AND %(event)s=ANY(correlate)))
             ORDER BY duplicate DESC NULLS LAST, id LIMIT 1 FOR UPDATE
        """
        fields = vars(alert)
        row = self._fetchone(query, fields)
        if row is None:
            # No row exists to lock on a simultaneous first receipt. Serialize
            # creators for this tenant/resource until INSERT commits, then take a
            # fresh READ COMMITTED snapshot. Independent established alerts
            # continue to use their normal row locks without an advisory lock.
            self._fetchone("""
                SELECT pg_advisory_xact_lock(hashtextextended(
                    jsonb_build_array(current_schema(), %(environment)s::text, %(resource)s::text,
                                      %(customer)s::text)::text, 0))
            """, fields)
            row = self._fetchone(query, fields)
        return IngestMatch(*row) if row else None

    def load_ingest_sender(self, match, customer):
        return self._fetchone(
            'SELECT * FROM alerts WHERE id=%(id)s AND customer IS NOT DISTINCT FROM %(customer)s',
            {'id': match.id, 'customer': customer or None},
        )

    def get_severity(self, alert):
        select = """
            SELECT severity FROM alerts
             WHERE environment=%(environment)s AND resource=%(resource)s
               AND ((event=%(event)s AND severity!=%(severity)s)
                OR (event!=%(event)s AND %(event)s=ANY(correlate)))
               AND {customer}
            """.format(customer='customer=%(customer)s' if alert.customer else 'customer IS NULL')
        return self._fetchone(select, vars(alert)).severity

    def get_status(self, alert):
        select = """
            SELECT status FROM alerts
             WHERE environment=%(environment)s AND resource=%(resource)s
              AND (event=%(event)s OR %(event)s=ANY(correlate))
              AND {customer}
            """.format(customer='customer=%(customer)s' if alert.customer else 'customer IS NULL')
        return self._fetchone(select, vars(alert)).status

    def is_duplicate(self, alert):
        select = """
            SELECT * FROM alerts
             WHERE environment=%(environment)s
               AND resource=%(resource)s
               AND event=%(event)s
               AND severity=%(severity)s
               AND {customer}
            """.format(customer='customer=%(customer)s' if alert.customer else 'customer IS NULL')
        return self._fetchone(select, vars(alert))

    def is_correlated(self, alert):
        select = """
            SELECT * FROM alerts
             WHERE environment=%(environment)s AND resource=%(resource)s
               AND ((event=%(event)s AND severity!=%(severity)s)
                OR (event!=%(event)s AND %(event)s=ANY(correlate)))
               AND {customer}
        """.format(customer='customer=%(customer)s' if alert.customer else 'customer IS NULL')
        return self._fetchone(select, vars(alert))

    def is_flapping(self, alert, window=1800, count=2):
        """
        Return true if alert severity has changed more than X times in Y seconds
        """
        select = """
            SELECT COUNT(*)
              FROM alerts, unnest(history) h
             WHERE environment=%(environment)s
               AND resource=%(resource)s
               AND h.event=%(event)s
               AND h.update_time > (NOW() at time zone 'utc' - INTERVAL '{window} seconds')
               AND h.type='severity'
               AND {customer}
        """.format(window=window, customer='customer=%(customer)s' if alert.customer else 'customer IS NULL')
        return self._fetchone(select, vars(alert)).count > count

    def dedup_alert(self, alert, history):
        """
        Update alert status, service, value, text, timeout and rawData, increment duplicate count and set
        repeat=True, and keep track of last receive id and time but don't append to history unless status changes.
        """
        alert.history = history
        limit = current_app.config['HISTORY_LIMIT']
        history_update = f'(%(history)s || history)[1:{limit}]'
        if history is None and type(limit) is int and 0 < limit <= 2**31 - 1:
            # Keep the original TOAST datum when the ordinary slice would be identical.
            # PostgreSQL checks the current row inside UPDATE, including after a lock wait.
            history_update = f"""CASE WHEN array_ndims(history)=1 AND array_lower(history,1)=1
                                       AND array_upper(history,1)<={limit}
                                      THEN history ELSE {history_update} END"""
        update = """
            UPDATE alerts
               SET status=%(status)s, service=%(service)s, value=%(value)s, text=%(text)s,
                   timeout=%(timeout)s, raw_data=%(raw_data)s, repeat=%(repeat)s,
                   last_receive_id=%(last_receive_id)s, last_receive_time=%(last_receive_time)s,
                   tags=ARRAY(SELECT DISTINCT UNNEST(tags || %(tags)s)), attributes=attributes || %(attributes)s,
                   duplicate_count=duplicate_count + 1, {update_time}, history={history_update}
             WHERE environment=%(environment)s
               AND resource=%(resource)s
               AND event=%(event)s
               AND severity=%(severity)s
               AND {customer}
         RETURNING *
        """.format(
            history_update=history_update,
            update_time='update_time=%(update_time)s' if alert.update_time else 'update_time=update_time',
            customer='customer=%(customer)s' if alert.customer else 'customer IS NULL'
        )
        return self._updateone(update, vars(alert), returning=True)

    def correlate_alert(self, alert, history):
        alert.history = history
        update = """
            UPDATE alerts
               SET event=%(event)s, severity=%(severity)s, status=%(status)s, service=%(service)s, value=%(value)s,
                   text=%(text)s, create_time=%(create_time)s, timeout=%(timeout)s, raw_data=%(raw_data)s,
                   duplicate_count=%(duplicate_count)s, repeat=%(repeat)s, previous_severity=%(previous_severity)s,
                   trend_indication=%(trend_indication)s, receive_time=%(receive_time)s, last_receive_id=%(last_receive_id)s,
                   last_receive_time=%(last_receive_time)s, tags=ARRAY(SELECT DISTINCT UNNEST(tags || %(tags)s)),
                   attributes=attributes || %(attributes)s, {update_time}, history=(%(history)s || history)[1:{limit}]
             WHERE environment=%(environment)s
               AND resource=%(resource)s
               AND ((event=%(event)s AND severity!=%(severity)s) OR (event!=%(event)s AND %(event)s=ANY(correlate)))
               AND {customer}
         RETURNING *
        """.format(
            limit=current_app.config['HISTORY_LIMIT'],
            update_time='update_time=%(update_time)s' if alert.update_time else 'update_time=update_time',
            customer='customer=%(customer)s' if alert.customer else 'customer IS NULL'
        )
        return self._updateone(update, vars(alert), returning=True)

    def create_alert(self, alert):
        insert = """
            INSERT INTO alerts (id, resource, event, environment, severity, correlate, status, service, "group",
                value, text, tags, attributes, origin, type, create_time, timeout, raw_data, customer,
                duplicate_count, repeat, previous_severity, trend_indication, receive_time, last_receive_id,
                last_receive_time, update_time, history)
            VALUES (%(id)s, %(resource)s, %(event)s, %(environment)s, %(severity)s, %(correlate)s, %(status)s,
                %(service)s, %(group)s, %(value)s, %(text)s, %(tags)s, %(attributes)s, %(origin)s,
                %(event_type)s, %(create_time)s, %(timeout)s, %(raw_data)s, %(customer)s, %(duplicate_count)s,
                %(repeat)s, %(previous_severity)s, %(trend_indication)s, %(receive_time)s, %(last_receive_id)s,
                %(last_receive_time)s, %(update_time)s, %(history)s::history[])
            RETURNING *
        """
        return self._insert(insert, vars(alert))

    def set_alert(self, id, severity, status, tags, attributes, timeout, previous_severity, update_time, history=None):
        update = """
            UPDATE alerts
               SET severity=%(severity)s, status=%(status)s, tags=ARRAY(SELECT DISTINCT UNNEST(tags || %(tags)s)),
                   attributes=%(attributes)s, timeout=%(timeout)s, previous_severity=%(previous_severity)s,
                   update_time=%(update_time)s, history=(%(change)s || history)[1:{limit}]
             WHERE id=%(id)s OR id LIKE %(like_id)s
         RETURNING *
        """.format(limit=current_app.config['HISTORY_LIMIT'])
        return self._updateone(update, {'id': id, 'like_id': self._action_id_pattern(id), 'severity': severity, 'status': status,
                                        'tags': tags, 'attributes': attributes, 'timeout': timeout,
                                        'previous_severity': previous_severity, 'update_time': update_time,
                                        'change': history}, returning=True)

    def get_alert(self, id, customers=None):
        customer = 'customer=ANY(%(customers)s)' if customers else '1=1'
        if CANONICAL_UUID.fullmatch(id):
            record = self._fetchone(f'SELECT * FROM alerts WHERE id=%(id)s AND {customer}',
                                    {'id': id, 'customers': customers})
            if record is not None:
                return record

        if (has_request_context() and current_app.config.get('FASTPATH_RECEIPT_ID_DETAIL') is True
                and request.method == 'GET' and request.endpoint == 'api.get_alert' and not request.args.get('view')
                and FULL_ID.fullmatch(id) and (type(self) is Backend or type(self).__bases__ == (Backend, Database))
                and all(name not in vars(self) and getattr(type(self), name) is method
                        for name, method in _STANDARD_DETAIL_METHODS.items())):
            found = find_receipt(self, id, customers, customer)
            if found is not NotImplemented:
                return found

        # A complete incoming UUID can also identify a duplicate's last receipt.
        select = f"""
            SELECT * FROM alerts
             WHERE (id ~* (%(id)s) OR last_receive_id ~* (%(id)s))
               AND {customer}
        """
        return self._fetchone(select, {'id': '^' + id, 'customers': customers})

    # STATUS, TAGS, ATTRIBUTES

    def set_status(self, id, status, timeout, update_time, history=None):
        update = """
            UPDATE alerts
            SET status=%(status)s, timeout=%(timeout)s, update_time=%(update_time)s, history=(%(change)s || history)[1:{limit}]
            WHERE id=%(id)s OR id LIKE %(like_id)s
            RETURNING *
        """.format(limit=current_app.config['HISTORY_LIMIT'])
        return self._updateone(update, {'id': id, 'like_id': id + '%', 'status': status, 'timeout': timeout, 'update_time': update_time, 'change': history}, returning=True)

    def tag_alert(self, id, tags):
        update = """
            UPDATE alerts
            SET tags=ARRAY(SELECT DISTINCT UNNEST(tags || %(tags)s))
            WHERE id=%(id)s OR id LIKE %(like_id)s
            RETURNING *
        """
        return self._updateone(update, {'id': id, 'like_id': self._action_id_pattern(id), 'tags': tags}, returning=True)

    def untag_alert(self, id, tags):
        update = """
            UPDATE alerts
            SET tags=(select array_agg(t) FROM unnest(tags) AS t WHERE NOT t=ANY(%(tags)s) )
            WHERE id=%(id)s OR id LIKE %(like_id)s
            RETURNING *
        """
        return self._updateone(update, {'id': id, 'like_id': id + '%', 'tags': tags}, returning=True)

    def update_tags(self, id, tags):
        update = """
            UPDATE alerts
            SET tags=%(tags)s
            WHERE id=%(id)s OR id LIKE %(like_id)s
            RETURNING *
        """
        return self._updateone(update, {'id': id, 'like_id': id + '%', 'tags': tags}, returning=True)

    def update_attributes(self, id, old_attrs, new_attrs):
        old_attrs.update(new_attrs)
        attrs = {k: v for k, v in old_attrs.items() if v is not None}

        update = """
            UPDATE alerts
            SET attributes=%(attrs)s
            WHERE id=%(id)s OR id LIKE %(like_id)s
            RETURNING attributes
        """
        return self._updateone(update, {'id': id, 'like_id': self._action_id_pattern(id), 'attrs': attrs}, returning=True).attributes

    def action_metadata_matches(self, alert):
        # Database.init_db mixes the selected backend into DatabaseImpl. A site
        # backend may attach independent effects to the original write methods.
        if type(self) is not Backend and type(self).__bases__ != (Backend, Database):
            return False
        if any(name in vars(self) for name in ('tag_alert', 'update_tags', 'update_attributes')):
            return False
        if not isinstance(alert.id, str) or not CANONICAL_UUID.fullmatch(alert.id):
            return False
        row = self._fetchone("""
            SELECT 1 FROM alerts WHERE id=%(id)s AND customer IS NOT DISTINCT FROM %(customer)s
                AND tags=%(tags)s::text[] AND attributes=%(attrs)s::jsonb
                AND NOT EXISTS (SELECT 1 FROM alerts WHERE id LIKE %(prefix)s AND id <> %(id)s)
        """, {'id': alert.id, 'prefix': alert.id + '%', 'customer': alert.customer, 'tags': alert.tags,
              'attrs': alert.attributes})
        if row is None:
            # This includes deleted rows. Let the original writes determine the
            # outcome, including any exception or attribute normalization.
            return False
        self._commit_statement()
        return True

    def patch_plugin_fields(self, alert, add_tags, remove_tags, set_attrs, remove_attrs):
        if type(self).update_tags is not Backend.update_tags or type(self).update_attributes is not Backend.update_attributes:
            return NotImplemented
        if not (add_tags or remove_tags or set_attrs or remove_attrs):
            # A plugin can add a null-valued key which never existed in the
            # database. Represent its deletion consistently in the response.
            alert.attributes = {k: v for k, v in alert.attributes.items() if v is not None}
            return alert
        # Combine both deltas in one transaction, applying them to the current row.
        # A concurrent desk tag or unrelated attribute must survive this post-hook.
        update = """
            UPDATE alerts
               SET tags = CASE WHEN %(edit_tags)s THEN ARRAY(
                       SELECT DISTINCT tag FROM unnest(tags || %(add)s::text[]) AS tags(tag)
                        WHERE NOT tag = ANY(%(remove)s::text[])
                   ) ELSE tags END,
                   attributes = (attributes - %(unset_attrs)s::text[]) || %(attrs)s::jsonb
             WHERE id=%(id)s AND customer IS NOT DISTINCT FROM %(customer)s
             RETURNING tags, attributes
        """
        return self._updateone(update, {'id': alert.id, 'customer': alert.customer,
                                        'edit_tags': bool(add_tags or remove_tags),
                                        'add': add_tags, 'remove': remove_tags,
                                        'attrs': set_attrs, 'unset_attrs': remove_attrs}, returning=True)

    def delete_alert(self, id):
        delete = """
            DELETE FROM alerts
            WHERE id=%(id)s OR id LIKE %(like_id)s
            RETURNING id
        """
        return self._deleteone(delete, {'id': id, 'like_id': id + '%'}, returning=True)

    # BULK

    def tag_alerts(self, query=None, tags=None):
        query = query or Query()
        update = f"""
            UPDATE alerts
            SET tags=ARRAY(SELECT DISTINCT UNNEST(tags || %(_tags)s))
            WHERE {query.where}
            RETURNING id
        """
        return [row[0] for row in self._updateall(update, {**query.vars, **{'_tags': tags}}, returning=True)]

    def untag_alerts(self, query=None, tags=None):
        query = query or Query()
        update = """
            UPDATE alerts
            SET tags=(select array_agg(t) FROM unnest(tags) AS t WHERE NOT t=ANY(%(_tags)s) )
            WHERE {where}
            RETURNING id
        """.format(where=query.where)
        return [row[0] for row in self._updateall(update, {**query.vars, **{'_tags': tags}}, returning=True)]

    def update_attributes_by_query(self, query=None, attributes=None):
        update = f"""
            UPDATE alerts
            SET attributes=attributes || %(_attributes)s
            WHERE {query.where}
            RETURNING id
        """
        return [row[0] for row in self._updateall(update, {**query.vars, **{'_attributes': attributes}}, returning=True)]

    def delete_alerts(self, query=None):
        query = query or Query()
        delete = f"""
            DELETE FROM alerts
            WHERE {query.where}
            RETURNING id
        """
        return [row[0] for row in self._deleteall(delete, query.vars, returning=True)]

    # SEARCH & HISTORY

    def add_history(self, id, history):
        update = """
            UPDATE alerts
               SET history=(%(history)s || history)[1:{limit}]
             WHERE id=%(id)s OR id LIKE %(like_id)s
         RETURNING *
        """.format(limit=current_app.config['HISTORY_LIMIT'])
        return self._updateone(update, {'id': id, 'like_id': id + '%', 'history': history}, returning=True)

    @staticmethod
    def _alert_projection(raw_data, history):
        if raw_data and history:
            return '*'
        return (
            'id, resource, event, environment, severity, correlate, status, service, "group", value, "text",'
            + 'tags, attributes, origin, type, create_time, timeout, {raw_data}, customer, duplicate_count, repeat,'
            + 'previous_severity, trend_indication, receive_time, last_receive_id, last_receive_time, update_time,'
            + '{history}'
        ).format(
            raw_data='raw_data' if raw_data else 'NULL as raw_data',
            history='history' if history else 'array[]::history[] as history'
        )

    def get_alerts(self, query=None, raw_data=False, history=False, page=None, page_size=None):
        return self._select_alert_page(query or Query(), self._alert_projection(raw_data, history), page, page_size)

    def get_counted_first_alert_page(self, query, raw_data, history, size):
        # Custom database loaders and distributions retain their own call sequence.
        if type(self) is not Backend and type(self).__bases__ != (Backend, Database):
            return NotImplemented
        if (raw_data and history) or type(query.vars) is not dict or '_counted_limit' in query.vars:
            return NotImplemented
        if any(name in vars(self) or getattr(type(self), name) is not shipped
               for name, shipped in _STANDARD_PAGE_METHODS.items()):
            return NotImplemented
        if not 1 <= size <= 100 or query.sort not in ('last_receive_time DESC', 'last_receive_time DESC,resource ASC'):
            return NotImplemented
        # Send the two distributions once. Separate typed arrays preserve SQL
        # NULL labels and the configured JSON decoder for actual alert fields.
        projection = self._alert_projection(raw_data, history)
        statement = f"""
            WITH first_page_counts AS (
                SELECT array_agg(severity::text ORDER BY severity) FILTER (WHERE by_severity=1) AS severity_names,
                       array_agg(count ORDER BY severity) FILTER (WHERE by_severity=1) AS severity_totals,
                       array_agg(status::text ORDER BY status) FILTER (WHERE by_severity=0) AS status_names,
                       array_agg(count ORDER BY status) FILTER (WHERE by_severity=0) AS status_totals
                  FROM ({self._severity_status_sql(query)}) AS buckets
            )
            SELECT page.*,
                   CASE WHEN page.ordinal IS NULL OR page.ordinal=1 THEN c.severity_names END AS severity_names,
                   CASE WHEN page.ordinal IS NULL OR page.ordinal=1 THEN c.severity_totals END AS severity_totals,
                   CASE WHEN page.ordinal IS NULL OR page.ordinal=1 THEN c.status_names END AS status_names,
                   CASE WHEN page.ordinal IS NULL OR page.ordinal=1 THEN c.status_totals END AS status_totals
              FROM first_page_counts AS c
              LEFT JOIN (
                  SELECT picked.*, row_number() OVER (ORDER BY {query.sort}) AS ordinal
                    FROM (SELECT {projection} FROM alerts
                           WHERE (SELECT severity_names IS NOT NULL FROM first_page_counts) AND ({query.where})
                           ORDER BY {query.sort} LIMIT %(_counted_limit)s) AS picked
              ) AS page ON TRUE
             ORDER BY page.ordinal
        """
        rows = self._fetchall(statement, dict(query.vars, _counted_limit=size))
        first = rows[0]
        severities = dict(zip(first.severity_names or (), first.severity_totals or ()))
        statuses = dict(zip(first.status_names or (), first.status_totals or ()))
        return severities, statuses, rows if first.ordinal is not None else []

    def get_bulk_alert_ids(self, query):
        if type(self).get_alerts is not Backend.get_alerts:
            return NotImplemented
        return [row.id for row in self._select_alert_page(query, 'id', 1, 1000)]

    def get_bulk_alert_batch(self, ids, customers):
        bindings = {'bulk_ids': ids}
        where = 'id=ANY(%(bulk_ids)s::text[])'
        if customers:
            where += ' AND customer=ANY(%(bulk_customers)s)'
            bindings['bulk_customers'] = customers
        query = Query(where, bindings, 'array_position(%(bulk_ids)s::text[], id)', ())
        return self.get_alerts(query, page=1, page_size=len(ids))

    def _select_alert_page(self, query, select, page, page_size):
        join = ''
        if 's.code' in query.sort:
            join += 'JOIN (VALUES {}) AS s(sev, code) ON alerts.severity = s.sev '.format(
                ', '.join((f"('{k}', {v})" for k, v in alarm_model.Severity.items()))
            )
        if 'st.state' in query.sort:
            join += 'JOIN (VALUES {}) AS st(sts, state) ON alerts.status = st.sts '.format(
                ', '.join((f"('{k}', '{v}')" for k, v in alarm_model.Status.items()))
            )
        select = f"""
            SELECT {select}
              FROM alerts {join}
             WHERE {query.where}
          ORDER BY {query.sort or 'last_receive_time'}
        """
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_operator_queue(self, query, limit, after=None):
        # The cursor includes a stable tie breaker for equal receipt timestamps.
        # Bind timestamps as strings to retain PostgreSQL's full microsecond precision.
        seek = ''
        bindings = dict(query.vars, _queue_limit=limit)
        if after is not None:
            bindings['_queue_time'], bindings['_queue_id'] = after
            seek = 'AND (last_receive_time, id) < (%(_queue_time)s::timestamp, %(_queue_id)s)'
        projection = (
            'id, resource, event, environment, severity, status, service, customer, '
            'duplicate_count AS "duplicateCount", last_receive_time AS "lastReceiveTime", update_time AS "updateTime"'
        )
        page = f"""SELECT {projection} FROM alerts WHERE {query.where} {seek}"""
        order = 'ORDER BY last_receive_time DESC, id DESC LIMIT %(_queue_limit)s'
        customers = query.vars.get('customers')
        unfiltered_scope = '(1=1\nAND customer=ANY(%(customers)s)) AND last_receive_time <= %(_queue_cutoff)s::timestamp'
        if not (current_app.extensions.get('fastpath.multi_customer_queue') and query.where == unfiltered_scope
                and query.vars.keys() == {'customers', '_queue_cutoff'} and isinstance(customers, list)
                and 2 <= len(customers) <= 16 and all(isinstance(name, str) for name in customers)):
            return self._fetchall(f'{page} {order}', bindings)
        # A row below rank K in its own customer cannot be in the global top K.
        # DISTINCT ON collapses rows shared by duplicate or collation-equivalent scope names.
        return self._fetchall(f"""
            SELECT DISTINCT ON (matched."lastReceiveTime", matched.id) matched.*
              FROM unnest(%(customers)s::text[]) AS scope(name)
              CROSS JOIN LATERAL ({page} AND alerts.customer=scope.name {order}) matched
             ORDER BY matched."lastReceiveTime" DESC, matched.id DESC LIMIT %(_queue_limit)s
        """, bindings)

    def get_alert_history(self, alert, page=None, page_size=None):
        return self._read_alert_history(alert, page, page_size)

    def get_recent_alert_history(self, alert):
        if (type(self).get_alert_history is not Backend.get_alert_history or
                type(self)._fetchall is not Backend._fetchall):
            return super().get_recent_alert_history(alert)
        return self._read_alert_history(alert, 1, 100, first_two=True)

    def _read_alert_history(self, alert, page, page_size, first_two=False):
        select = """
            SELECT resource, environment, service, "group", tags, attributes, origin, customer, h.*
              FROM alerts, unnest(history[1:{limit}]) h
             WHERE environment=%(environment)s AND resource=%(resource)s
               AND (h.event=%(event)s OR %(event)s=ANY(correlate))
               AND {customer}
          ORDER BY update_time DESC
            """.format(
            customer='customer=%(customer)s' if alert.customer else 'customer IS NULL',
            limit=current_app.config['HISTORY_LIMIT']
        )
        if first_two:
            # Keep the original SQL limit. A different top-N sort can reorder
            # entries with equal update_time and alter the alarm transition.
            rows = self._select_rows(select + ' LIMIT 100 OFFSET 0', vars(alert), fetch_size=2)
        else:
            rows = self._fetchall(select, vars(alert), limit=page_size, offset=(page - 1) * page_size)
        return [
            Record(
                id=h.id,
                resource=h.resource,
                event=h.event,
                environment=h.environment,
                severity=h.severity,
                status=h.status,
                service=h.service,
                group=h.group,
                value=h.value,
                text=h.text,
                tags=h.tags,
                attributes=h.attributes,
                origin=h.origin,
                update_time=h.update_time,
                user=getattr(h, 'user', None),
                timeout=getattr(h, 'timeout', None),
                type=h.type,
                customer=h.customer
            ) for h in rows
        ]

    def get_history(self, query=None, page=None, page_size=None):
        query = query or Query()
        if 'id' in query.vars:
            select = """
                SELECT a.id
                  FROM alerts a, unnest(history[1:{limit}]) h
                 WHERE h.id LIKE %(id)s
            """.format(limit=current_app.config['HISTORY_LIMIT'])
            query.vars['id'] = self._fetchone(select, query.vars)

        select = """
            SELECT resource, environment, service, "group", tags, attributes, origin, customer, h.*
              FROM alerts, unnest(history[1:{limit}]) h
             WHERE {where}
          ORDER BY update_time DESC
        """.format(where=query.where, limit=current_app.config['HISTORY_LIMIT'])

        indexed = None
        if current_app.extensions.get('fastpath.indexed_history'):
            indexed = indexed_page(query, page, page_size, current_app.config['HISTORY_LIMIT'])
        if indexed is None:
            rows = self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)
        else:
            rows = self._fetchall(*indexed)

        return [
            Record(
                id=h.id,
                resource=h.resource,
                event=h.event,
                environment=h.environment,
                severity=h.severity,
                status=h.status,
                service=h.service,
                group=h.group,
                value=h.value,
                text=h.text,
                tags=h.tags,
                attributes=h.attributes,
                origin=h.origin,
                update_time=h.update_time,
                user=getattr(h, 'user', None),
                timeout=getattr(h, 'timeout', None),
                type=h.type,
                customer=h.customer
            ) for h in rows
        ]

    # COUNTS

    def get_count(self, query=None):
        query = query or Query()
        select = f"""
            SELECT COUNT(1) FROM alerts
             WHERE {query.where}
        """
        return self._fetchone(select, query.vars).count

    def get_counts(self, query=None, group=None):
        query = query or Query()
        if group is None:
            raise ValueError('Must define a group')
        select = """
            SELECT {group} AS group_value, COUNT(*) FROM alerts
             WHERE {where}
            GROUP BY {group}
        """.format(where=query.where, group=Alerts.group_column(group))
        return {s.group_value: s.count for s in self._fetchall(select, query.vars)}

    def get_counts_by_severity(self, query=None):
        query = query or Query()
        select = f"""
            SELECT severity, COUNT(*) FROM alerts
             WHERE {query.where}
            GROUP BY severity
        """
        return {s.severity: s.count for s in self._fetchall(select, query.vars)}

    def get_counts_by_status(self, query=None):
        query = query or Query()
        select = f"""
            SELECT status, COUNT(*) FROM alerts
            WHERE {query.where}
            GROUP BY status
        """
        return {s.status: s.count for s in self._fetchall(select, query.vars)}

    @staticmethod
    def _severity_status_sql(query):
        source = f'alerts WHERE {query.where}'
        aggregate = 'COUNT(*)'
        if has_app_context() and current_app.config.get('FASTPATH_PAIRED_COUNTS') is True:
            # The inner aggregate can use partial aggregation in parallel workers.
            # Reduce in PostgreSQL so imported status/severity combinations never
            # expand the number of rows sent to the application.
            source = f'(SELECT severity, status, COUNT(*) AS n FROM {source} GROUP BY severity, status) AS pairs'
            aggregate = 'SUM(n)::bigint'
        return f"""
            SELECT severity, status, GROUPING(status) AS by_severity, {aggregate} AS count
              FROM {source}
          GROUP BY GROUPING SETS ((severity), (status))
        """

    def get_severity_status_counts(self, query=None):
        # A site backend can override either distribution independently.
        if (type(self).get_counts_by_severity is not Backend.get_counts_by_severity or
                type(self).get_counts_by_status is not Backend.get_counts_by_status):
            return super().get_severity_status_counts(query)

        query = query or Query()
        select = self._severity_status_sql(query)
        severity_counts, status_counts = {}, {}
        for row in self._fetchall(select, query.vars):
            if row.by_severity:
                severity_counts[row.severity] = row.count
            else:
                status_counts[row.status] = row.count
        return severity_counts, status_counts

    @staticmethod
    def _topn_group(query, relation):
        group = query.group or 'event'
        if isinstance(group, (list, tuple)):
            group = group[0]
        if group == 'svc':
            return group, 'svc'  # element produced by UNNEST(service)
        return group, f'{relation}.{Alerts.group_column(group)}'

    def get_topn_count(self, query=None, topn=100):
        query = query or Query()
        group, column = self._topn_group(query, 'alerts')

        select = """
            SELECT {group} AS group_value, COUNT(1) as count, SUM(duplicate_count) AS duplicate_count,
                   array_agg(DISTINCT environment) AS environments, array_agg(DISTINCT svc) AS services,
                   array_agg(DISTINCT ARRAY[id, resource]) AS resources
              FROM alerts, UNNEST (service) svc
             WHERE {where}
          GROUP BY {group}
          ORDER BY count DESC
        """.format(where=query.where, group=column)
        return [
            {
                'count': t.count,
                'duplicateCount': t.duplicate_count,
                'environments': t.environments,
                'services': t.services,
                group: t.group_value,
                'resources': [{'id': r[0], 'resource': r[1], 'href': absolute_url(f'/alert/{r[0]}')} for r in t.resources]
            } for t in self._fetchall(select, query.vars, limit=topn)
        ]

    def get_topn_flapping(self, query=None, topn=100):
        query = query or Query()
        group, column = self._topn_group(query, 'topn')
        select = """
            WITH topn AS (SELECT * FROM alerts WHERE {where})
            SELECT {group} AS group_value, COUNT(1) as count, SUM(duplicate_count) AS duplicate_count,
                   array_agg(DISTINCT environment) AS environments, array_agg(DISTINCT svc) AS services,
                   array_agg(DISTINCT ARRAY[topn.id, resource]) AS resources
              FROM topn, UNNEST (service) svc, UNNEST (history) hist
             WHERE hist.type='severity'
          GROUP BY {group}
          ORDER BY count DESC
        """.format(where=query.where, group=column)
        return [
            {
                'count': t.count,
                'duplicateCount': t.duplicate_count,
                'environments': t.environments,
                'services': t.services,
                group: t.group_value,
                'resources': [{'id': r[0], 'resource': r[1], 'href': absolute_url(f'/alert/{r[0]}')} for r in t.resources]
            } for t in self._fetchall(select, query.vars, limit=topn)
        ]

    def get_topn_standing(self, query=None, topn=100):
        query = query or Query()
        group, column = self._topn_group(query, 'topn')
        select = """
            WITH topn AS (SELECT * FROM alerts WHERE {where})
            SELECT {group} AS group_value, COUNT(1) as count, SUM(duplicate_count) AS duplicate_count,
                   SUM(last_receive_time - create_time) as life_time,
                   array_agg(DISTINCT environment) AS environments, array_agg(DISTINCT svc) AS services,
                   array_agg(DISTINCT ARRAY[topn.id, resource]) AS resources
              FROM topn, UNNEST (service) svc, UNNEST (history) hist
             WHERE hist.type='severity'
          GROUP BY {group}
          ORDER BY life_time DESC
        """.format(where=query.where, group=column)
        return [
            {
                'count': t.count,
                'duplicateCount': t.duplicate_count,
                'environments': t.environments,
                'services': t.services,
                group: t.group_value,
                'resources': [{'id': r[0], 'resource': r[1], 'href': absolute_url(f'/alert/{r[0]}')} for r in t.resources]
            } for t in self._fetchall(select, query.vars, limit=topn)
        ]

    # ENVIRONMENTS

    @staticmethod
    def _label_scope(query):
        # Alerts.from_params supplies this binding from the caller's authorized customers.
        return 'customer=ANY(%(customers)s)' if 'customers' in query.vars else 'TRUE'

    def _get_label_counts(self, query, *, services, limit, offset=0):
        labels = 'environment, svc' if services else 'environment'
        columns = 'environment, svc AS service' if services else 'environment'
        source = 'alerts CROSS JOIN LATERAL unnest(alerts.service) AS listing(svc)' if services else 'alerts'
        # A visible label with no matches for a search filter has zero counts. The
        # authorization predicate limits the labels themselves before aggregation.
        select = f"""
            WITH counts AS (
                SELECT {labels}, severity, status, GROUPING(severity, status) AS grouping_id,
                       COUNT(*) FILTER (WHERE {query.where}) AS hits
                  FROM {source}
                 WHERE {self._label_scope(query)}
              GROUP BY {labels}, GROUPING SETS ((severity), (status), ())
            )
            SELECT {columns}, MAX(hits) FILTER (WHERE grouping_id = 3) AS count,
                   COALESCE(jsonb_object_agg(severity, hits) FILTER (
                       WHERE grouping_id = 1 AND hits > 0 AND severity IS NOT NULL AND severity <> ''
                   ), '{{}}'::jsonb) AS "severityCounts",
                   COALESCE(jsonb_object_agg(status, hits) FILTER (
                       WHERE grouping_id = 2 AND hits > 0 AND status IS NOT NULL AND status <> ''
                   ), '{{}}'::jsonb) AS "statusCounts"
              FROM counts
          GROUP BY {labels}
          ORDER BY {labels}
        """
        return [row._asdict() for row in self._fetchall(select, query.vars, limit=limit, offset=offset)]

    def get_environments(self, query=None, page=1, page_size=1000):
        return self._get_label_counts(query or Query(), services=False, limit=page_size, offset=(page - 1) * page_size)

    def get_environments_count(self, query=None):
        query = query or Query()
        select = f"""
            SELECT COUNT(*) FROM (
                SELECT DISTINCT environment FROM alerts WHERE {self._label_scope(query)}
            ) AS visible
        """
        return self._fetchone(select, query.vars).count

    # SERVICES

    def get_services(self, query=None, topn=1000):
        return self._get_label_counts(query or Query(), services=True, limit=topn)

    # ALERT GROUPS

    def get_alert_groups(self, query=None, topn=1000):
        query = query or Query()
        select = f"""
            SELECT environment, "group", count(1) FROM alerts
            WHERE {query.where}
            GROUP BY environment, "group"
        """
        return [
            {
                'environment': g.environment,
                'group': g.group,
                'count': g.count
            } for g in self._fetchall(select, query.vars, limit=topn)]

    # ALERT TAGS

    def get_alert_tags(self, query=None, topn=1000):
        query = query or Query()
        select = """
            SELECT environment, tag, count(1) FROM alerts, UNNEST(tags) tag
            WHERE {where}
            GROUP BY environment, tag
        """.format(where=query.where)
        return [{'environment': t.environment, 'tag': t.tag, 'count': t.count} for t in self._fetchall(select, query.vars, limit=topn)]

    # BLACKOUTS

    def create_blackout(self, blackout):
        insert = """
            INSERT INTO blackouts (id, priority, environment, service, resource, event,
                "group", tags, origin, customer, start_time, end_time,
                duration, "user", create_time, text)
            VALUES (%(id)s, %(priority)s, %(environment)s, %(service)s, %(resource)s, %(event)s,
                %(group)s, %(tags)s, %(origin)s, %(customer)s, %(start_time)s, %(end_time)s,
                %(duration)s, %(user)s, %(create_time)s, %(text)s)
            RETURNING *, duration AS remaining
        """
        return self._insert(insert, vars(blackout))

    def get_blackout(self, id, customers=None):
        select = """
            SELECT *, GREATEST(EXTRACT(EPOCH FROM (end_time - GREATEST(start_time, NOW() at time zone 'utc'))), 0) AS remaining
            FROM blackouts
            WHERE id=%(id)s
              AND {customer}
        """.format(customer='customer=ANY(%(customers)s)' if customers else '1=1')
        return self._fetchone(select, {'id': id, 'customers': customers})

    def get_blackouts(self, query=None, page=None, page_size=None):
        query = query or Query()
        select = """
            SELECT *, GREATEST(EXTRACT(EPOCH FROM (end_time - GREATEST(start_time, NOW() at time zone 'utc'))), 0) AS remaining
              FROM blackouts
             WHERE {where}
          ORDER BY {order}
        """.format(where=query.where, order=query.sort)
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_blackouts_count(self, query=None):
        query = query or Query()
        select = f"""
            SELECT COUNT(1) FROM blackouts
             WHERE {query.where}
        """
        return self._fetchone(select, query.vars).count

    def is_blackout_period(self, alert):
        select = """
            SELECT 1
            FROM blackouts
            WHERE start_time <= %(create_time)s AND end_time > %(create_time)s
              AND environment=%(environment)s
              AND (resource IS NULL OR resource=%(resource)s)
              AND (service IS NULL OR service='{}' OR service <@ %(service)s)
              AND (event IS NULL OR event=%(event)s)
              AND ("group" IS NULL OR "group"=%(group)s)
              AND (tags IS NULL OR tags='{}' OR tags <@ %(tags)s)
              AND (origin IS NULL OR origin=%(origin)s)
        """
        if current_app.config['CUSTOMER_VIEWS']:
            select += ' AND (customer IS NULL OR customer=%(customer)s)'
        return self._fetchone(select + ' LIMIT 1', vars(alert)) is not None

    def update_blackout(self, id, **kwargs):
        update = """
            UPDATE blackouts
            SET
        """
        if kwargs.get('environment') is not None:
            update += 'environment=%(environment)s, '
        if 'service' in kwargs:
            update += 'service=%(service)s, '
        if 'resource' in kwargs:
            update += 'resource=%(resource)s, '
        if 'event' in kwargs:
            update += 'event=%(event)s, '
        if 'group' in kwargs:
            update += '"group"=%(group)s, '
        if 'tags' in kwargs:
            update += 'tags=%(tags)s, '
        if 'origin' in kwargs:
            update += 'origin=%(origin)s, '
        if 'customer' in kwargs:
            update += 'customer=%(customer)s, '
        if kwargs.get('startTime') is not None:
            update += 'start_time=%(startTime)s, '
        if kwargs.get('endTime') is not None:
            update += 'end_time=%(endTime)s, '
        if 'duration' in kwargs:
            update += 'duration=%(duration)s, '
        if 'text' in kwargs:
            update += 'text=%(text)s, '
        update += """
            "user"=COALESCE(%(user)s, "user")
            WHERE id=%(id)s
            RETURNING *, GREATEST(EXTRACT(EPOCH FROM (end_time - GREATEST(start_time, NOW() at time zone 'utc'))), 0) AS remaining
        """
        kwargs['id'] = id
        kwargs['user'] = kwargs.get('user')
        return self._updateone(update, kwargs, returning=True)

    def delete_blackout(self, id):
        delete = """
            DELETE FROM blackouts
            WHERE id=%s
            RETURNING id
        """
        return self._deleteone(delete, (id,), returning=True)

    # HEARTBEATS

    def upsert_heartbeat(self, heartbeat):
        upsert = """
            INSERT INTO heartbeats (id, origin, tags, attributes, type, create_time, timeout, receive_time, customer)
            VALUES (%(id)s, %(origin)s, %(tags)s, %(attributes)s, %(event_type)s, %(create_time)s, %(timeout)s, %(receive_time)s, %(customer)s)
            ON CONFLICT (origin, COALESCE(customer, '')) DO UPDATE
                SET tags=%(tags)s, attributes=%(attributes)s, create_time=%(create_time)s, timeout=%(timeout)s, receive_time=%(receive_time)s
            RETURNING *,
                   EXTRACT(EPOCH FROM (receive_time - create_time)) AS latency,
                   EXTRACT(EPOCH FROM (NOW() - receive_time)) AS since
        """
        return self._upsert(upsert, vars(heartbeat))

    def get_heartbeat(self, id, customers=None):
        select = """
            SELECT *,
                   EXTRACT(EPOCH FROM (receive_time - create_time)) AS latency,
                   EXTRACT(EPOCH FROM (NOW() - receive_time)) AS since
              FROM heartbeats
             WHERE (id=%(id)s OR id LIKE %(like_id)s)
               AND {customer}
        """.format(customer='customer=ANY(%(customers)s)' if customers else '1=1')
        return self._fetchone(select, {'id': id, 'like_id': id + '%', 'customers': customers})

    def get_heartbeats(self, query=None, page=None, page_size=None):
        query = query or Query()
        select = """
            SELECT *,
                   EXTRACT(EPOCH FROM (receive_time - create_time)) AS latency,
                   EXTRACT(EPOCH FROM (NOW() - receive_time)) AS since
              FROM heartbeats
             WHERE {where}
          ORDER BY {order}
        """.format(where=query.where, order=query.sort)
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_heartbeats_by_status(self, status=None, query=None, page=None, page_size=None):
        status = status or list()
        query = query or Query()

        swhere = ''
        if status:
            q = list()
            if HeartbeatStatus.OK in status:
                q.append(
                    """
                    (EXTRACT(EPOCH FROM (NOW() at time zone 'utc' - receive_time)) <= timeout
                    AND EXTRACT(EPOCH FROM (receive_time - create_time)) * 1000 <= {max_latency})
                    """.format(max_latency=current_app.config['HEARTBEAT_MAX_LATENCY']))
            if HeartbeatStatus.Expired in status:
                q.append("(EXTRACT(EPOCH FROM (NOW() at time zone 'utc' - receive_time)) > timeout)")
            if HeartbeatStatus.Slow in status:
                q.append(
                    """
                    (EXTRACT(EPOCH FROM (NOW() at time zone 'utc' - receive_time)) <= timeout
                    AND EXTRACT(EPOCH FROM (receive_time - create_time)) * 1000 > {max_latency})
                    """.format(max_latency=current_app.config['HEARTBEAT_MAX_LATENCY']))
            if q:
                swhere = 'AND (' + ' OR '.join(q) + ')'

        select = """
            SELECT *,
                   EXTRACT(EPOCH FROM (receive_time - create_time)) AS latency,
                   EXTRACT(EPOCH FROM (NOW() - receive_time)) AS since
              FROM heartbeats
             WHERE {where}
             {swhere}
          ORDER BY {order}
        """.format(where=query.where, swhere=swhere, order=query.sort)
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_heartbeats_count(self, query=None):
        query = query or Query()
        select = f"""
            SELECT COUNT(1) FROM heartbeats
             WHERE {query.where}
        """
        return self._fetchone(select, query.vars).count

    def delete_heartbeat(self, id):
        delete = """
            DELETE FROM heartbeats
            WHERE id=%(id)s OR id LIKE %(like_id)s
            RETURNING id
        """
        return self._deleteone(delete, {'id': id, 'like_id': id + '%'}, returning=True)

    # API KEYS

    def create_key(self, key):
        insert = """
            INSERT INTO keys (id, key, "user", scopes, text, expire_time, "count", last_used_time, customer)
            VALUES (%(id)s, %(key)s, %(user)s, %(scopes)s, %(text)s, %(expire_time)s, %(count)s, %(last_used_time)s, %(customer)s)
            RETURNING *
        """
        return self._insert(insert, vars(key))

    def get_key(self, key, user=None):
        select = f"""
            SELECT * FROM keys
             WHERE (id=%(key)s OR key=%(key)s)
               AND {'"user"=%(user)s' if user else '1=1'}
        """
        return self._fetchone(select, {'key': key, 'user': user})

    def get_keys(self, query=None, page=None, page_size=None):
        query = query or Query()
        select = f"""
            SELECT * FROM keys
             WHERE {query.where}
          ORDER BY {query.sort}
        """
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_keys_by_user(self, user):
        select = """
            SELECT * FROM keys
             WHERE "user"=%s
        """
        return self._fetchall(select, (user,))

    def get_keys_count(self, query=None):
        query = query or Query()
        select = f"""
            SELECT COUNT(1) FROM keys
             WHERE {query.where}
        """
        return self._fetchone(select, query.vars).count

    def update_key(self, key, **kwargs):
        update = """
            UPDATE keys
            SET
        """
        if 'user' in kwargs:
            update += '"user"=%(user)s, '
        if 'scopes' in kwargs:
            update += 'scopes=%(scopes)s, '
        if 'text' in kwargs:
            update += 'text=%(text)s, '
        if 'expireTime' in kwargs:
            update += 'expire_time=%(expireTime)s, '
        if 'customer' in kwargs:
            update += 'customer=%(customer)s, '
        update += """
            id=id
            WHERE (id=%(key)s OR key=%(key)s)
            RETURNING *
        """
        kwargs['key'] = key
        return self._updateone(update, kwargs, returning=True)

    def verify_and_record_key(self, key, validate):
        # Respect custom readers/accounting and transactions owned by callers.
        if (type(self).get_key is not Backend.get_key or
                type(self).update_key_last_used is not Backend.update_key_last_used or
                type(self)._fetchone is not Backend._fetchone or
                type(self)._updateone is not Backend._updateone):
            return NotImplemented
        conn = self.get_db()
        if conn.autocommit or conn.get_transaction_status() != TRANSACTION_STATUS_IDLE:
            return NotImplemented

        # Read and lock matching rows once. The model receives its pre-update
        # usage values. Its normal scope/expiry checks run before commit so
        # malformed records and a key expiring during lock wait cannot be used.
        sql = """
            WITH matched AS MATERIALIZED (
                SELECT * FROM keys WHERE id=%(key)s OR key=%(key)s FOR UPDATE
            ), chosen AS MATERIALIZED (
                SELECT * FROM matched LIMIT 1
            ), used AS (
                UPDATE keys k SET last_used_time=NOW() AT TIME ZONE 'utc', count=k.count+1
                FROM matched m WHERE k.id=m.id
                  AND EXISTS (SELECT 1 FROM chosen
                              WHERE expire_time IS NULL OR expire_time > %(now)s::timestamp)
                RETURNING k.id
            )
            SELECT chosen.*, used.id IS NOT NULL AS accounted FROM chosen LEFT JOIN used USING (id)
        """
        try:
            with conn.cursor() as cursor:
                bindings = {'key': key, 'now': datetime.utcnow().isoformat()}
                self._log(cursor, sql, bindings)
                cursor.execute(sql, bindings)
                row = cursor.fetchone()
                info = validate(row)
                if row and not row.accounted:
                    info = None
        except Exception:
            conn.rollback()
            raise
        if info is None:
            conn.rollback()
        else:
            conn.commit()
        return info

    def update_key_last_used(self, key):
        update = """
            UPDATE keys
            SET last_used_time=NOW() at time zone 'utc', count=count + 1
            WHERE id=%s OR key=%s
        """
        return self._updateone(update, (key, key))

    def delete_key(self, key):
        delete = """
            DELETE FROM keys
            WHERE id=%s OR key=%s
            RETURNING key
        """
        return self._deleteone(delete, (key, key), returning=True)

    # USERS

    def create_user(self, user):
        insert = """
            INSERT INTO users (id, name, login, password, email, status, roles, attributes,
                create_time, last_login, text, update_time, email_verified)
            VALUES (%(id)s, %(name)s, %(login)s, %(password)s, %(email)s, %(status)s, %(roles)s, %(attributes)s, %(create_time)s,
                %(last_login)s, %(text)s, %(update_time)s, %(email_verified)s)
            RETURNING *
        """
        return self._insert(insert, vars(user))

    def get_user(self, id):
        select = """SELECT * FROM users WHERE id=%s"""
        return self._fetchone(select, (id,))

    def get_users(self, query=None, page=None, page_size=None):
        query = query or Query()
        select = f"""
            SELECT * FROM users
             WHERE {query.where}
          ORDER BY {query.sort}
        """
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_users_count(self, query=None):
        query = query or Query()
        select = f"""
            SELECT COUNT(1) FROM users
             WHERE {query.where}
        """
        return self._fetchone(select, query.vars).count

    def get_user_by_username(self, username):
        select = """SELECT * FROM users WHERE login=%s OR email=%s"""
        return self._fetchone(select, (username, username))

    def get_user_by_email(self, email):
        select = """SELECT * FROM users WHERE email=%s"""
        return self._fetchone(select, (email,))

    def get_user_by_hash(self, hash):
        select = """SELECT * FROM users WHERE hash=%s"""
        return self._fetchone(select, (hash,))

    def update_last_login(self, id):
        update = """
            UPDATE users
            SET last_login=NOW() at time zone 'utc'
            WHERE id=%s
        """
        return self._updateone(update, (id,))

    def update_user(self, id, **kwargs):
        update = """
            UPDATE users
            SET
        """
        if kwargs.get('name', None) is not None:
            update += 'name=%(name)s, '
        if kwargs.get('login', None) is not None:
            update += 'login=%(login)s, '
        if kwargs.get('password', None) is not None:
            update += 'password=%(password)s, '
        if kwargs.get('email', None) is not None:
            update += 'email=%(email)s, '
        if kwargs.get('status', None) is not None:
            update += 'status=%(status)s, '
        if kwargs.get('roles', None) is not None:
            update += 'roles=%(roles)s, '
        if kwargs.get('attributes', None) is not None:
            update += 'attributes=attributes || %(attributes)s, '
        if kwargs.get('text', None) is not None:
            update += 'text=%(text)s, '
        if kwargs.get('email_verified', None) is not None:
            update += 'email_verified=%(email_verified)s, '
        update += """
            update_time=NOW() at time zone 'utc'
            WHERE id=%(id)s
            RETURNING *
        """
        kwargs['id'] = id
        return self._updateone(update, kwargs, returning=True)

    def update_user_attributes(self, id, old_attrs, new_attrs):
        from alerta.utils.collections import merge
        merge(old_attrs, new_attrs)
        attrs = {k: v for k, v in old_attrs.items() if v is not None}
        update = """
            UPDATE users
               SET attributes=%(attrs)s, update_time=NOW() at time zone 'utc'
             WHERE id=%(id)s
            RETURNING id
        """
        return bool(self._updateone(update, {'id': id, 'attrs': attrs}, returning=True))

    def delete_user(self, id):
        delete = """
            DELETE FROM users
            WHERE id=%s
            RETURNING id
        """
        return self._deleteone(delete, (id,), returning=True)

    def set_email_hash(self, id, hash):
        update = """
            UPDATE users
            SET hash=%s, update_time=NOW() at time zone 'utc'
            WHERE id=%s
        """
        return self._updateone(update, (hash, id))

    # GROUPS

    def create_group(self, group):
        insert = """
            INSERT INTO groups (id, name, text)
            VALUES (%(id)s, %(name)s, %(text)s)
            RETURNING *, 0 AS count
        """
        return self._insert(insert, vars(group))

    def get_group(self, id):
        select = """SELECT *, COALESCE(CARDINALITY(users), 0) AS count FROM groups WHERE id=%s"""
        return self._fetchone(select, (id,))

    def get_groups(self, query=None, page=None, page_size=None):
        query = query or Query()
        select = """
            SELECT *, COALESCE(CARDINALITY(users), 0) AS count FROM groups
             WHERE {where}
          ORDER BY {order}
        """.format(where=query.where, order=query.sort)
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_groups_count(self, query=None):
        query = query or Query()
        select = f"""
            SELECT COUNT(1) FROM groups
             WHERE {query.where}
        """
        return self._fetchone(select, query.vars).count

    def get_group_users(self, id):
        select = """
            SELECT u.id, u.login, u.email, u.name, u.status
              FROM (SELECT id, UNNEST(users) as uid FROM groups) g
            INNER JOIN users u on g.uid = u.id
            WHERE g.id = %s
        """
        return self._fetchall(select, (id,))

    def update_group(self, id, **kwargs):
        update = """
            UPDATE groups
            SET
        """
        if kwargs.get('name', None) is not None:
            update += 'name=%(name)s, '
        if kwargs.get('text', None) is not None:
            update += 'text=%(text)s, '
        update += """
            update_time=NOW() at time zone 'utc'
            WHERE id=%(id)s
            RETURNING *, COALESCE(CARDINALITY(users), 0) AS count
        """
        kwargs['id'] = id
        return self._updateone(update, kwargs, returning=True)

    def add_user_to_group(self, group, user):
        update = """
            UPDATE groups
            SET users=ARRAY(SELECT DISTINCT UNNEST(users || %(users)s))
            WHERE id=%(id)s
            RETURNING *
        """
        return self._updateone(update, {'id': group, 'users': [user]}, returning=True)

    def remove_user_from_group(self, group, user):
        update = """
            UPDATE groups
            SET users=(select array_agg(u) FROM unnest(users) AS u WHERE NOT u=%(user)s )
            WHERE id=%(id)s
            RETURNING *
        """
        return self._updateone(update, {'id': group, 'user': user}, returning=True)

    def delete_group(self, id):
        delete = """
            DELETE FROM groups
            WHERE id=%s
            RETURNING id
        """
        return self._deleteone(delete, (id,), returning=True)

    def get_groups_by_user(self, user):
        select = """
            SELECT *, COALESCE(CARDINALITY(users), 0) AS count
              FROM groups
            WHERE %s=ANY(users)
        """
        return self._fetchall(select, (user,))

    # PERMISSIONS

    def create_perm(self, perm):
        insert = """
            INSERT INTO perms (id, match, scopes)
            VALUES (%(id)s, %(match)s, %(scopes)s)
            RETURNING *
        """
        return self._insert(insert, vars(perm))

    def get_perm(self, id):
        select = """SELECT * FROM perms WHERE id=%s"""
        return self._fetchone(select, (id,))

    def get_perms(self, query=None, page=None, page_size=None):
        query = query or Query()
        select = f"""
            SELECT * FROM perms
             WHERE {query.where}
          ORDER BY {query.sort}
        """
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_perms_count(self, query=None):
        query = query or Query()
        select = f"""
            SELECT COUNT(1) FROM perms
             WHERE {query.where}
        """
        return self._fetchone(select, query.vars).count

    def update_perm(self, id, **kwargs):
        update = """
            UPDATE perms
            SET
        """
        if 'match' in kwargs:
            update += 'match=%(match)s, '
        if 'scopes' in kwargs:
            update += 'scopes=%(scopes)s, '
        update += """
            id=%(id)s
            WHERE id=%(id)s
            RETURNING *
        """
        kwargs['id'] = id
        return self._updateone(update, kwargs, returning=True)

    def delete_perm(self, id):
        delete = """
            DELETE FROM perms
            WHERE id=%s
            RETURNING id
        """
        return self._deleteone(delete, (id,), returning=True)

    def get_scopes_by_match(self, login, matches):
        if login in current_app.config['ADMIN_USERS']:
            return ADMIN_SCOPES

        scopes = list()
        for match in matches:
            if match in current_app.config['ADMIN_ROLES']:
                return ADMIN_SCOPES
            if match in current_app.config['USER_ROLES']:
                scopes.extend(current_app.config['USER_DEFAULT_SCOPES'])
            if match in current_app.config['GUEST_ROLES']:
                scopes.extend(current_app.config['GUEST_DEFAULT_SCOPES'])
            select = """SELECT scopes FROM perms WHERE match=%s"""
            response = self._fetchone(select, (match,))
            if response:
                scopes.extend(response.scopes)
        return sorted(set(scopes))

    # CUSTOMERS

    def create_customer(self, customer):
        insert = """
            INSERT INTO customers (id, match, customer)
            VALUES (%(id)s, %(match)s, %(customer)s)
            RETURNING *
        """
        return self._insert(insert, vars(customer))

    def get_customer(self, id):
        select = """SELECT * FROM customers WHERE id=%s"""
        return self._fetchone(select, (id,))

    def get_customers(self, query=None, page=None, page_size=None):
        query = query or Query()
        select = f"""
            SELECT * FROM customers
             WHERE {query.where}
          ORDER BY {query.sort}
        """
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_customers_count(self, query=None):
        query = query or Query()
        select = f"""
            SELECT COUNT(1) FROM customers
             WHERE {query.where}
        """
        return self._fetchone(select, query.vars).count

    def update_customer(self, id, **kwargs):
        update = """
            UPDATE customers
            SET
        """
        if 'match' in kwargs:
            update += 'match=%(match)s, '
        if 'customer' in kwargs:
            update += 'customer=%(customer)s, '
        update += """
            id=%(id)s
            WHERE id=%(id)s
            RETURNING *
        """
        kwargs['id'] = id
        return self._updateone(update, kwargs, returning=True)

    def delete_customer(self, id):
        delete = """
            DELETE FROM customers
            WHERE id=%s
            RETURNING id
        """
        return self._deleteone(delete, (id,), returning=True)

    def get_customers_by_match(self, login, matches):
        if login in current_app.config['ADMIN_USERS']:
            return '*'  # all customers

        customers = []
        for match in [login] + matches:
            select = """SELECT customer FROM customers WHERE match=%s"""
            response = self._fetchall(select, (match,))
            if response:
                customers.extend([r.customer for r in response])

        if customers:
            if '*' in customers:
                return '*'  # all customers
            return customers

        raise NoCustomerMatch(f"No customer lookup configured for user '{login}' or '{','.join(matches)}'")

    # NOTES

    def create_note(self, note):
        insert = """
            INSERT INTO notes (id, text, "user", attributes, type,
                create_time, update_time, alert, customer)
            VALUES (%(id)s, %(text)s, %(user)s, %(attributes)s, %(note_type)s,
                %(create_time)s, %(update_time)s, %(alert)s, %(customer)s)
            RETURNING *
        """
        return self._insert(insert, vars(note))

    def get_note(self, id):
        select = """
            SELECT * FROM notes
            WHERE id=%s
        """
        return self._fetchone(select, (id,))

    def get_notes(self, query=None, page=None, page_size=None):
        query = query or Query()
        select = f"""
            SELECT * FROM notes
             WHERE {query.where}
          ORDER BY {query.sort or 'create_time'}
        """
        return self._fetchall(select, query.vars, limit=page_size, offset=(page - 1) * page_size)

    def get_alert_notes(self, id, page=None, page_size=None):
        select = """
            SELECT * FROM notes
             WHERE alert ~* (%s)
        """
        return self._fetchall(select, (id,), limit=page_size, offset=(page - 1) * page_size)

    def get_customer_notes(self, customer, page=None, page_size=None):
        select = """
            SELECT * FROM notes
             WHERE customer=%s
        """
        return self._fetchall(select, (customer,), limit=page_size, offset=(page - 1) * page_size)

    def update_note(self, id, **kwargs):
        update = """
            UPDATE notes
            SET
        """
        if kwargs.get('text', None) is not None:
            update += 'text=%(text)s, '
        if kwargs.get('attributes', None) is not None:
            update += 'attributes=attributes || %(attributes)s, '
        update += """
            "user"=COALESCE(%(user)s, "user"),
            update_time=NOW() at time zone 'utc'
            WHERE id=%(id)s
            RETURNING *
        """
        kwargs['id'] = id
        kwargs['user'] = kwargs.get('user')
        return self._updateone(update, kwargs, returning=True)

    def delete_note(self, id):
        delete = """
            DELETE FROM notes
            WHERE id=%s
            RETURNING id
        """
        return self._deleteone(delete, (id,), returning=True)

    # METRICS

    def get_metrics(self, type=None):
        select = """SELECT * FROM metrics"""
        if type:
            select += ' WHERE type=%s'
        return self._fetchall(select, (type,))

    def management_snapshot(self, gauge):
        # One statement snapshot for all persisted counters and the live total.
        # An old persisted gauge can exist after switching from legacy scrapes.
        query = """
            SELECT "group", name, title, description, value, count, total_time, type FROM metrics
             WHERE type IN ('counter', 'gauge', 'timer')
               AND ("group", name, type) != (%(group)s, %(name)s, 'gauge')
            UNION ALL
            SELECT %(group)s, %(name)s, %(title)s, %(description)s, COUNT(*), NULL, NULL, 'gauge' FROM alerts
        """
        return self._fetchall(query, vars(gauge))

    def set_gauge(self, gauge):
        upsert = """
            INSERT INTO metrics ("group", name, title, description, value, type)
            VALUES (%(group)s, %(name)s, %(title)s, %(description)s, %(value)s, %(type)s)
            ON CONFLICT ("group", name, type) DO UPDATE
                SET value=%(value)s
            RETURNING *
        """
        return self._upsert(upsert, vars(gauge))

    def inc_counter(self, counter):
        upsert = """
            INSERT INTO metrics ("group", name, title, description, count, type)
            VALUES (%(group)s, %(name)s, %(title)s, %(description)s, %(count)s, %(type)s)
            ON CONFLICT ("group", name, type) DO UPDATE
                SET count=metrics.count + %(count)s
            RETURNING *
        """
        return self._upsert(upsert, vars(counter))

    def update_timer(self, timer):
        upsert = """
            INSERT INTO metrics ("group", name, title, description, count, total_time, type)
            VALUES (%(group)s, %(name)s, %(title)s, %(description)s, %(count)s, %(total_time)s, %(type)s)
            ON CONFLICT ("group", name, type) DO UPDATE
                SET count=metrics.count + %(count)s, total_time=metrics.total_time + %(total_time)s
            RETURNING *
        """
        return self._upsert(upsert, vars(timer))

    # HOUSEKEEPING

    def get_expired(self, expired_threshold, info_threshold):
        # delete 'closed' or 'expired' alerts older than "expired_threshold" seconds
        # and 'informational' alerts older than "info_threshold" seconds

        if expired_threshold:
            delete = """
                DELETE FROM alerts
                 WHERE (status IN ('closed', 'expired')
                        AND last_receive_time < (NOW() at time zone 'utc' - INTERVAL '%(expired_threshold)s seconds'))
            """
            self._deleteall(delete, {'expired_threshold': expired_threshold})

        if info_threshold:
            delete = """
                DELETE FROM alerts
                 WHERE (severity=%(inform_severity)s
                        AND last_receive_time < (NOW() at time zone 'utc' - INTERVAL '%(info_threshold)s seconds'))
            """
            self._deleteall(delete, {'inform_severity': alarm_model.DEFAULT_INFORM_SEVERITY, 'info_threshold': info_threshold})

        # get list of alerts to be newly expired
        select = """
            SELECT *
              FROM alerts
             WHERE status NOT IN ('expired') AND COALESCE(timeout, {timeout})!=0
               AND (last_receive_time + INTERVAL '1 second' * timeout) < NOW() at time zone 'utc'
        """.format(timeout=current_app.config['ALERT_TIMEOUT'])

        return self._fetchall(select, {})

    def get_unshelve(self):
        # get list of alerts to be unshelved
        select = """
            SELECT DISTINCT ON (a.id) a.*
              FROM alerts a, UNNEST(history) h
             WHERE a.status='shelved'
               AND h.type='shelve'
               AND h.status='shelved'
               AND COALESCE(h.timeout, {timeout})!=0
               AND (a.update_time + INTERVAL '1 second' * h.timeout) < NOW() at time zone 'utc'
          ORDER BY a.id, a.update_time DESC
        """.format(timeout=current_app.config['SHELVE_TIMEOUT'])
        return self._fetchall(select, {})

    def get_unack(self):
        # get list of alerts to be unack'ed
        select = """
            SELECT DISTINCT ON (a.id) a.*
              FROM alerts a, UNNEST(history) h
             WHERE a.status='ack'
               AND h.type='ack'
               AND h.status='ack'
               AND COALESCE(h.timeout, {timeout})!=0
               AND (a.update_time + INTERVAL '1 second' * h.timeout) < NOW() at time zone 'utc'
          ORDER BY a.id, a.update_time DESC
        """.format(timeout=current_app.config['ACK_TIMEOUT'])
        return self._fetchall(select, {})

    @contextmanager
    def hold_ingest_lock(self):
        conn = self.get_db()
        token = _ingest_hook_connection.set(conn)
        try:
            yield
        except BaseException:
            conn.rollback()
            raise
        finally:
            _ingest_hook_connection.reset(token)
        # The enclosing deduplication or correlation commits the complete transition.

    @contextmanager
    def atomic_desk_ack(self):
        """The caller owns the transaction and has locked one exact alert."""
        token = _desk_ack_connection.set(self.get_db())
        try:
            yield
        finally:
            _desk_ack_connection.reset(token)

    def _action_id_pattern(self, id):
        return id if _desk_ack_connection.get() is not None else id + '%'

    def _commit_statement(self):
        conn = self.get_db()
        if _ingest_hook_connection.get() is not conn and _desk_ack_connection.get() is not conn:
            conn.commit()

    # SQL HELPERS

    def _insert(self, query, vars):
        """
        Insert, with return.
        """
        cursor = self.get_db().cursor()
        self._log(cursor, query, vars)
        cursor.execute(query, vars)
        self._commit_statement()
        return cursor.fetchone()

    def _fetchone(self, query, vars):
        """
        Return none or one row.
        """
        cursor = self.get_db().cursor()
        self._log(cursor, query, vars)
        cursor.execute(query, vars)
        return cursor.fetchone()

    def _fetchall(self, query, vars, limit=None, offset=0):
        """
        Return multiple rows.
        """
        if limit is not None:
            query += f' LIMIT {limit} OFFSET {offset}'
        return self._select_rows(query, vars)

    def _select_rows(self, query, vars, fetch_size=None):
        with self.get_db().cursor() as cursor:
            self._log(cursor, query, vars)
            cursor.execute(query, vars)
            return cursor.fetchall() if fetch_size is None else cursor.fetchmany(fetch_size)

    def _updateone(self, query, vars, returning=False):
        """
        Update, with optional return.
        """
        cursor = self.get_db().cursor()
        self._log(cursor, query, vars)
        cursor.execute(query, vars)
        self._commit_statement()
        return cursor.fetchone() if returning else None

    def _updateall(self, query, vars, returning=False):
        """
        Update, with optional return.
        """
        cursor = self.get_db().cursor()
        self._log(cursor, query, vars)
        cursor.execute(query, vars)
        self._commit_statement()
        return cursor.fetchall() if returning else None

    def _upsert(self, query, vars):
        """
        Insert or update, with return.
        """
        return self._insert(query, vars)

    def _deleteone(self, query, vars, returning=False):
        """
        Delete, with optional return.
        """
        cursor = self.get_db().cursor()
        self._log(cursor, query, vars)
        cursor.execute(query, vars)
        self._commit_statement()
        return cursor.fetchone() if returning else None

    def _deleteall(self, query, vars, returning=False):
        """
        Delete multiple rows, with optional return.
        """
        cursor = self.get_db().cursor()
        self._log(cursor, query, vars)
        cursor.execute(query, vars)
        self._commit_statement()
        return cursor.fetchall() if returning else None

    def _log(self, cursor, query, vars):
        # Fastpath: never render bound values (which can include tokens and alert data)
        # into the application log. Avoid adapting every query a second time.
        current_app.logger.debug("Executing PostgreSQL statement")


# Save the shipped implementations at definition time so a site replacing a
# method on the concrete loader keeps its original two-call pathway.
_STANDARD_PAGE_METHODS = {
    name: getattr(Backend, name) for name in (
        'get_alerts', '_select_alert_page', 'get_severity_status_counts',
        'get_counts_by_severity', 'get_counts_by_status',
    )
}
_STANDARD_DETAIL_METHODS = {name: getattr(Backend, name) for name in ('get_alert', '_fetchone', '_fetchall', '_select_rows')}
