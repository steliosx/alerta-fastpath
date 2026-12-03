"""Report the installed Fastpath wheel's receipt-schema decision using read-only catalog queries."""
from contextlib import closing
from hashlib import sha256
import json
import sys

import psycopg2

from alerta.database.backends.postgres.receipt_detail import CAPABILITY


def inspect_schema(connection):
    connection.set_session(readonly=True, isolation_level='REPEATABLE READ')
    with connection.cursor() as cursor:
        cursor.execute("SET LOCAL statement_timeout = '3s'")
        cursor.execute("SET LOCAL lock_timeout = '1s'")
        cursor.execute("""
            SELECT pg_catalog.current_setting('server_version'),
                   pg_catalog.current_setting('transaction_read_only'),
                   pg_catalog.current_database(), pg_catalog.current_schemas(false), pg_catalog.pg_is_in_recovery(),
                   pg_catalog.to_regclass('alerts')::oid
        """)
        version, read_only, database, schemas, in_recovery, alerts_oid = cursor.fetchone()
        report = {'postgres': version, 'database': database, 'search_path': schemas,
                  'transaction_read_only': read_only == 'on', 'in_recovery': in_recovery, 'alerts_visible': alerts_oid is not None,
                  'capability_sha256': sha256(CAPABILITY.encode()).hexdigest()}
        if alerts_oid is None:
            return dict(report, receipt_schema_eligible=False)
        cursor.execute("""
            SELECT n.nspname, t.relname FROM pg_catalog.pg_class t
              JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace WHERE t.oid = %s
        """, (alerts_oid,))
        schema, table = cursor.fetchone()
        report['relation'] = {'schema': schema, 'table': table}
        cursor.execute(CAPABILITY)
        report['receipt_schema_eligible'] = cursor.fetchone()[0] is True
        cursor.execute("""
            SELECT a.attname, n.nspname, c.collname
              FROM pg_catalog.pg_attribute a
              JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation
              JOIN pg_catalog.pg_namespace n ON n.oid = c.collnamespace
             WHERE a.attrelid = %s AND a.attname IN ('id','last_receive_id')
               AND NOT a.attisdropped
             ORDER BY a.attname
        """, (alerts_oid,))
        report['column_collations'] = {name: [schema, coll] for name, schema, coll in cursor}
        cursor.execute("""
            SELECT x.relname, i.indisvalid, i.indisready, i.indislive
              FROM pg_catalog.pg_index i
              JOIN pg_catalog.pg_class x ON x.oid = i.indexrelid
             WHERE i.indrelid = %s AND x.relname IN
                   ('fastpath_detail_unusual_id', 'fastpath_detail_changed_receipt')
             ORDER BY x.relname
        """, (alerts_oid,))
        report['named_indexes'] = {name: {'valid': valid, 'ready': ready, 'live': live}
                                   for name, valid, ready, live in cursor}
        return report


def main():
    stage = 'connect'
    try:
        with closing(psycopg2.connect('', connect_timeout=4, application_name='fastpath-receipt-preflight')) as connection:
            stage = 'catalog'
            result = inspect_schema(connection)
    except psycopg2.Error as error:
        # An exception's text can include connection details supplied by libpq.
        print(json.dumps({'check': 'unavailable', 'stage': stage, 'sqlstate': error.pgcode}), file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0 if result['receipt_schema_eligible'] else 2


if __name__ == '__main__':
    sys.exit(main())
