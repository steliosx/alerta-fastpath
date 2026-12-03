#!/usr/bin/env python3
"""DBA-operated, direct PostgreSQL session. See docs/indexed-history-deployment.md."""
import argparse
import json
import sys
from pathlib import Path

import psycopg2
from psycopg2 import sql


FUNCTION = 'fastpath_history_peak_100_v1'
INDEXES = [FUNCTION + '_all', FUNCTION + '_customer']
MIGRATION = Path(__file__).resolve().parents[1] / 'alerta/sql/indexed_history.sql'


class MigrationError(Exception):
    pass


def one(cur, statement, args=()):
    cur.execute(statement, args)
    return cur.fetchone()[0]


def check_table(cur):
    ready = one(cur, """
        SELECT EXISTS (
            SELECT 1 FROM pg_class a JOIN pg_index pk ON pk.indrelid = a.oid
              JOIN pg_attribute id ON id.attrelid = a.oid AND id.attname = 'id'
             WHERE a.oid = 'alerts'::regclass AND a.relnamespace = current_schema()::regnamespace
               AND a.relkind = 'r' AND a.relpersistence = 'p' AND NOT a.relhassubclass
               AND pk.indisprimary AND pk.indimmediate AND pk.indisvalid
               AND pk.indnkeyatts = 1 AND pk.indkey[0] = id.attnum)
    """)
    if not ready:
        raise MigrationError('Expected a permanent ordinary alerts table with a nondeferred id primary key')


def function_body(cur, name):
    # The lookup fixes the name and argument type. The remainder of pg_get_functiondef
    # includes return type, language, flags, SET clauses and the parsed SQL body.
    value = one(cur, 'SELECT pg_get_functiondef(to_regprocedure(%s))', (name + '(history[])',))
    if value is None:
        return None
    return value.split('\n', 1)[1]


def index_state(cur, name, table):
    oid = one(cur, 'SELECT to_regclass(%s)::oid', (name,))
    if oid is None:
        return None
    cur.execute("""
        SELECT i.indisvalid AND i.indisready AND i.indislive, i.indrelid = %s::regclass,
               am.amname, i.indisunique, i.indisprimary, i.indisexclusion,
               i.indnkeyatts, i.indnatts, i.indoption::text, i.indclass::text,
               i.indcollation::text, r.reloptions, pg_get_expr(i.indpred, i.indrelid),
               ARRAY(SELECT pg_get_indexdef(i.indexrelid, n, false)
                       FROM generate_series(1, i.indnatts) AS n)
          FROM pg_index i JOIN pg_class r ON r.oid = i.indexrelid
          JOIN pg_am am ON am.oid = r.relam WHERE i.indexrelid = %s::oid
    """, (table, oid))
    row = cur.fetchone()
    if not row or not row[1]:
        raise MigrationError(f'{name} exists and is not an index on the expected table')
    return row[0], list(row[2:])


def metadata(cur):
    cur.execute("""
        SELECT (pg_control_system()).system_identifier::text, current_database(),
               (SELECT oid FROM pg_database WHERE datname=current_database()),
               current_schema(), current_schema()::regnamespace::oid, 'alerts'::regclass::oid,
               current_setting('server_version_num')::int / 10000
    """)
    return list(cur.fetchone())


def install(cur, schema):
    if one(cur, 'SELECT pg_is_in_recovery()'):
        raise MigrationError('Install requires the writable primary')
    if not one(cur, 'SELECT pg_try_advisory_lock(hashtextextended(current_database() || %s, 173026))',
               (schema,)):
        raise MigrationError('Another indexed-history installer holds the lock')
    cur.execute("SET synchronous_commit TO local")
    identity = metadata(cur)  # Check access to the physical cluster identity before permanent DDL.
    check_table(cur)
    # Use this server's own parser/deparser for definition comparison, including
    # collation, operator class, direction, indexed columns, partial predicate and body.
    function, *indexes, analyze = [s.strip() for s in MIGRATION.read_text().split('-- migration step\n')[1:]]
    if len(indexes) != len(INDEXES):
        raise MigrationError('Unexpected indexed-history migration layout')
    cur.execute('CREATE TEMP TABLE indexed_history_ddl_reference (LIKE alerts)')
    cur.execute(function.replace('CREATE FUNCTION ' + FUNCTION + '(', 'CREATE FUNCTION pg_temp.peak_reference('))
    reference_body = function_body(cur, 'pg_temp.peak_reference')
    target_function = sql.Identifier(schema, FUNCTION).as_string(cur)
    body = function_body(cur, target_function)
    if body is None:
        cur.execute(function)
        body = function_body(cur, target_function)
    if reference_body is None or body != reference_body:
        raise MigrationError('Existing v1 function differs from the shipped parsed definition')
    shapes = {}
    for name, create in zip(INDEXES, indexes):
        reference = 'ref_' + name
        cur.execute(create.replace('CREATE INDEX CONCURRENTLY ' + name, 'CREATE INDEX ' + reference)
                    .replace('ON alerts (', 'ON pg_temp.indexed_history_ddl_reference ('))
        _, expected = index_state(cur, 'pg_temp.' + reference, 'pg_temp.indexed_history_ddl_reference')
        target = sql.Identifier(schema, name).as_string(cur)
        state = index_state(cur, target, 'alerts')
        if state is None:
            cur.execute(create)
            state = index_state(cur, target, 'alerts')
        if state is None or state[1] != expected:
            raise MigrationError(f'{name} differs from the shipped index definition')
        if not state[0]:
            raise MigrationError(f'{name} has the expected definition but is invalid/unready; see recovery instructions')
        shapes[name] = expected
    # Retrying after an interruption between the second build and ANALYZE must also finish this step.
    cur.execute(analyze)
    cur.execute('SELECT pg_current_wal_insert_lsn()::text, left(pg_walfile_name(pg_current_wal_insert_lsn()), 8)')
    lsn, timeline = cur.fetchone()
    print(json.dumps({'version': 1, 'identity': identity, 'function': body, 'indexes': shapes,
                      'primary_lsn': lsn, 'primary_timeline': int(timeline, 16)}, indent=2))


def verify(cur, schema, manifest, role):
    if manifest.get('version') != 1 or metadata(cur) != manifest['identity']:
        raise MigrationError('Manifest version, physical cluster, database, schema, table or server major differs')
    if set(manifest['indexes']) != set(INDEXES):
        raise MigrationError('Manifest lacks the two expected index definitions')
    check_table(cur)
    if not manifest['function'] or function_body(cur, sql.Identifier(schema, FUNCTION).as_string(cur)) != manifest['function']:
        raise MigrationError('Function differs from the source-verified primary manifest')
    for name in INDEXES:
        state = index_state(cur, sql.Identifier(schema, name).as_string(cur), 'alerts')
        if state is None or not state[0] or state[1] != manifest['indexes'][name]:
            raise MigrationError(f'{name} is missing, invalid or differs from the primary manifest')
    standby = one(cur, 'SELECT pg_is_in_recovery()')
    if standby != (role == 'standby'):
        raise MigrationError('Current server role differs from the requested verification role')
    if standby:
        cur.execute("""
            SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn,
                   EXISTS (SELECT 1 FROM pg_stat_wal_receiver
                            WHERE status='streaming' AND received_tli=%s)
        """, (manifest['primary_lsn'], manifest['primary_timeline']))
        if cur.fetchone() != (True, True):
            raise MigrationError('Standby has not replayed the fence or is not streaming the recorded timeline')
    print(f'Verified {role} catalog' + (' and WAL replay fence' if standby else ''))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('install', 'verify'))
    parser.add_argument('--schema', required=True)
    parser.add_argument('--role', choices=('primary', 'standby'))
    parser.add_argument('--manifest', type=Path)
    args = parser.parse_args()
    if args.mode == 'verify' and not (args.manifest and args.role):
        parser.error('verify requires --manifest and --role')
    if args.mode == 'install' and (args.manifest or args.role):
        parser.error('install writes the primary manifest to stdout')
    conn = psycopg2.connect('')  # libpq service or PG* environment; never log the connection string
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            if args.mode == 'verify':
                cur.execute('BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            cur.execute(sql.SQL('SET search_path TO {}, pg_temp').format(sql.Identifier(args.schema)))
            if one(cur, 'SELECT current_schema()') != args.schema or args.schema.startswith('pg_'):
                raise MigrationError('Expected a visible application schema')
            if args.mode == 'install':
                install(cur, args.schema)
            else:
                verify(cur, args.schema, json.loads(args.manifest.read_text()), args.role)
    finally:
        conn.close()


if __name__ == '__main__':
    try:
        main()
    except (MigrationError, psycopg2.Error) as exc:
        sys.exit(str(exc).strip())
