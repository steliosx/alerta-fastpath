"""Run a two-desk Chromium check against a private, seeded PostgreSQL/Gunicorn instance."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import json
from http.client import HTTPConnection
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from uuid import uuid4

import psycopg2

from pool_matrix import ROOT, command, daemon, db_url, matrix, row_id, transport, wait_ready


DESK_USERS = ('desk-one@example.invalid', 'desk-two@example.invalid')


def prepare_recovery(lab, env, source, sql, rows):
    target = row_id(rows - 4)
    decoy = row_id(rows)
    # Put the decoy first in an unscoped queue and give it the target's exact search value.
    sql('sample', f"""
        UPDATE alerts SET customer = 'west';
        UPDATE alerts SET customer = 'east', resource = 'node-{rows - 4}' WHERE id = '{decoy}';
        CREATE TABLE recovery_decoy AS SELECT * FROM alerts WHERE id = '{decoy}' AND status = 'open';
        ANALYZE alerts;
    """)
    # The CLI issues keys for configured admins. Only its provisioning processes
    # see this override. Both users are ordinary operators in the HTTP workers.
    key_env = dict(env, ADMIN_USERS=','.join(DESK_USERS), DATABASE_URL=db_url('sample', lab), PYTHONPATH=str(source))
    keys = [
        command([str(Path(sys.executable).parent / 'alertad'), 'key', '--username', user, '--customer', 'west',
                 '--scope', 'read:alerts', '--scope', 'write:alerts', '--duration', '3600'], key_env, lab)
        for user in DESK_USERS
    ]
    if len(set(keys)) != 2 or any(len(value) != 40 for value in keys):
        raise RuntimeError('Expected distinct disposable credentials for both desks')
    return dict(key=keys[0], colleagueKey=keys[1], targetId=target, decoyId=decoy)


def check_recovery(sql, target, decoy, expected_entries):
    ack_rows = int(sql('sample', "SELECT count(*) FROM alerts WHERE status = 'ack'"))
    target_history = int(sql('sample', f"""
        SELECT count(*)
        FROM alerts a CROSS JOIN LATERAL unnest(a.history) h
        WHERE a.id = '{target}' AND a.customer = 'west' AND a.status = 'ack' AND cardinality(a.history) = {expected_entries}
          AND h.id = a.id AND h.status = 'ack' AND h.type = 'ack' AND h."user" = '{DESK_USERS[0]}'
    """))
    if ack_rows != 1 or target_history != expected_entries:
        raise RuntimeError(f'Expected one acknowledged alert and {expected_entries} ACK history entries by the first desk')
    unchanged = int(sql('sample', f"""
        SELECT count(*) FROM alerts a JOIN recovery_decoy d ON a.id = d.id
        WHERE a.id = '{decoy}' AND a.customer = 'east' AND a.status = 'open' AND to_jsonb(a) = to_jsonb(d)
    """))
    if unchanged != 1:
        raise RuntimeError('The foreign-tenant decoy changed during recovery')
    return dict(persisted_ack_rows=ack_rows, target_ack_history_entries=target_history, unchanged_foreign_decoys=unchanged)


def check_transfer(port, admin_key, sql, target):
    """An operator authorized on both sides retries the identical intent after a transfer."""
    nonce = f'v2.{int(time.time())}.{uuid4()}'
    headers = {'Authorization': 'Key ' + admin_key, 'Content-Type': 'application/json', 'Idempotency-Key': nonce}
    def ack():
        with closing(HTTPConnection('127.0.0.1', port, timeout=5)) as conn:
            conn.request('PUT', f'/operator/alerts/{target}/ack', body=b'{"action":"ack"}', headers=headers)
            reply = conn.getresponse()
            return reply.status, json.loads(reply.read(4096))
    if ack() != (200, {'status': 'ok', 'actionState': 'completed'}):
        raise RuntimeError('Expected the admin ACK to complete before the ownership transfer')
    http, _ = transport(port, '', admin_key)('PUT', f'/alert/{target}/action', b'{"action":"unack"}')
    if http != 200:
        raise RuntimeError('Could not reopen the synthetic transfer fixture')
    sql('sample', f"UPDATE alerts SET customer = 'east' WHERE id = '{target}' AND customer = 'west'")
    status, body = ack()
    if status != 409 or body.get('errors') != ['ack_intent_conflict']:
        raise RuntimeError('A transferred alert should conflict with the original intent binding')
    result = sql('sample', f"SELECT status, cardinality(history), customer FROM alerts WHERE id = '{target}'")
    if result != 'open|2|east':
        raise RuntimeError('A replay mutated the transferred alert')
    return dict(transfer_retry=409, final_status='open', history_entries=2)


def run_while_target_locked(lab, env, target, driver, replay=False):
    """Let the browser reconcile an open row while its original UPDATE is blocked inside PostgreSQL."""
    with ThreadPoolExecutor(max_workers=1) as executor, closing(psycopg2.connect(
        db_url('sample', lab), user=env['PGUSER'], password=env['PGPASSWORD'], connect_timeout=3,
        options='-c statement_timeout=3s',
    )) as conn, conn.cursor() as cur:
        cur.execute('SELECT id FROM alerts WHERE id=%s FOR UPDATE NOWAIT', (target,))
        if cur.fetchone() != (target,):
            raise RuntimeError('Late-commit target is missing')
        pending = executor.submit(driver)
        # The second writer may wait for the first one's tuple lock, so follow
        # the blocker chain from this connection rather than only its direct waiters.
        for required in (1, 2):
            deadline = time.monotonic() + 30
            while True:
                if pending.done():
                    pending.result()
                    raise RuntimeError('Browser exited before the late-commit barrier')
                cur.execute('SELECT pg_stat_clear_snapshot()')
                cur.execute("""
                    WITH RECURSIVE blocked(pid) AS (
                        SELECT pg_backend_pid()
                        UNION
                        SELECT a.pid FROM pg_stat_activity a JOIN blocked b ON b.pid = ANY(pg_blocking_pids(a.pid))
                        WHERE a.datname=current_database() AND a.wait_event_type='Lock'
                          AND (a.query ~* '^[[:space:]]*UPDATE[[:space:]]+alerts[[:space:]]'
                               OR a.query ~* '^[[:space:]]*SELECT [*] FROM alerts WHERE id = .+ FOR UPDATE')
                    ) SELECT count(*) - 1 FROM blocked
                """)
                waiting = cur.fetchone()[0]
                if replay and required == 2:
                    if waiting != 1:
                        raise RuntimeError('Replay changed the number of blocked alert writers')
                    if (lab / 'retry-returned-pending').is_file():
                        break
                elif waiting == required:
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(f'Expected {required} blocked alert UPDATE(s) before releasing the row')
                time.sleep(0.025)
            if required == 1:
                (lab / 'original-update-blocked').touch(exist_ok=False)
        conn.rollback()
        return pending.result()


@contextmanager
def lab_api(source, lab, env, key, database_url, *, pool_size=4):
    app_env = dict(env, PYTHONPATH=str(source), LAB_CHECKOUT=str(source), LAB_ARM='native',
                   DATABASE_URL=database_url, LAB_POOL_SIZE=str(pool_size))
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(64)
        port = listener.getsockname()[1]
        gunicorn = Path(sys.executable).parent / 'gunicorn'
        argv = [str(gunicorn), '--workers', '1', '--threads', '4', '--bind',
                f'fd://{listener.fileno()}', 'lab_app:create_app()']
        with daemon(argv, app_env, lab, lab / 'gunicorn.log', (listener.fileno(),)) as proc:
            wait_ready(proc, lambda: transport(port, '', key)('GET', '/alerts/count')[0] == 200)
            yield port


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', required=True, action='store_true')
    parser.add_argument('--rows', type=int, choices=(1000, 100000), default=1000)
    parser.add_argument('--working-tree', action='store_true', help='Unpinned developer smoke only')
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--recovery', action='store_true', help='Run search cancellation and ambiguous write checks')
    modes.add_argument('--late-commit', action='store_true', help='Retry while an earlier submitted ACK is still blocked in PostgreSQL')
    modes.add_argument('--replay-late-commit', action='store_true', help='Retry one protected intent while its original ACK is blocked')
    args = parser.parse_args()
    late = args.late_commit or args.replay_late_commit
    browser = shutil.which(os.environ.get('CHROMIUM_PATH', 'chromium'))
    if not browser or not shutil.which('node'):
        parser.error('Install Chromium, Node.js and playwright-core first.')

    def experiment(lab, env, key, cmd, sql, baseline, head):
        source = ROOT if args.working_tree else lab / 'candidate'
        if not (source / 'alerta/views/operator.py').is_file():
            raise RuntimeError('The selected source has no operator console.')
        with (lab / 'conf.py').open('a') as conf:
            conf.write('\nFASTPATH_OPERATOR_CONSOLE = True\nAUTO_REFRESH_INTERVAL = 700\n')
            if args.recovery or late:
                conf.write('CUSTOMER_VIEWS = True\n')
            if args.replay_late_commit:
                conf.write('FASTPATH_OPERATOR_REPLAY_ACK = True\nPLUGINS = []\n')
        # Select the benchmark encoding at the private WSGI ingress. Browsers reserve
        # Accept-Encoding for their network stack. The application still compresses
        # the real response and Chromium still transfers and decodes it.
        with (lab / 'lab_app.py').open('a') as wrapper:
            wrapper.write('''
_original_factory = create_app
def create_app():
    app = _original_factory()
    original = app.wsgi_app
    def selected_encoding(environ, start_response):
        wanted = environ.pop("HTTP_X_FASTPATH_LAB_ENCODING", None)
        if wanted in ("identity", "gzip"):
            environ["HTTP_ACCEPT_ENCODING"] = wanted
        return original(environ, start_response)
    app.wsgi_app = selected_encoding
    return app
''')
        cmd('createdb', '-T', 'seed', 'sample')
        inputs = dict(key=key, rows=args.rows)
        recovery = args.recovery or late
        if recovery:
            inputs.update(prepare_recovery(lab, env, source, sql, args.rows))
        if late:
            inputs['lateWaitFile'] = str(lab / 'original-update-blocked')
            if args.replay_late_commit:
                inputs['retryPendingFile'] = str(lab / 'retry-returned-pending')
                inputs['staleId'] = row_id(args.rows - 3)
        with lab_api(source, lab, env, inputs['key'], db_url('sample', lab)) as port:
            def driver():
                script = 'operator_recovery.cjs' if recovery else 'operator_browser.cjs'
                result = subprocess.run(
                    ['node', str(ROOT / 'bench' / script)], input=json.dumps(dict(port=port, **inputs)),
                    env=dict(os.environ, CHROMIUM_PATH=browser), capture_output=True, text=True, timeout=110,
                )
                if result.returncode:
                    # The harness only reports sanitized step names and failure types.
                    raise RuntimeError(result.stderr.strip() or 'Chromium check failed')
                return json.loads(result.stdout)

            measurements = (run_while_target_locked(lab, env, inputs['targetId'], driver, args.replay_late_commit)
                            if late else driver())
            if args.replay_late_commit:
                measurements['tenant_transfer'] = check_transfer(port, key, sql, row_id(args.rows - 2))
        if recovery:
            measurements.update(check_recovery(sql, inputs['targetId'], inputs['decoyId'], 2 if args.late_commit else 1))
        if args.replay_late_commit:
            receipts = sql('sample', "SELECT outcome,count(*) FROM fastpath_ack_receipts GROUP BY outcome ORDER BY outcome")
            if receipts.splitlines() != ['completed|3', 'rejected|1']:
                raise RuntimeError('Unexpected durable ACK receipt outcomes')
            stale = inputs['staleId']
            history = sql('sample', f"""
                SELECT status, cardinality(history), (history[1]).type, (history[2]).type
                FROM alerts WHERE id = '{stale}'
            """)
            if history != 'open|2|unack|ack':
                raise RuntimeError('The rejected replay modified the reopened alert')
            measurements['durable_receipts'] = {'completed': 3, 'rejected': 1}
        return dict(source=head, working_tree=args.working_tree, rows=args.rows, postgres=cmd('postgres', '--version'),
                    **measurements)

    with tempfile.TemporaryDirectory(prefix='fp-desk-') as directory:
        print(json.dumps(matrix(Path(directory), args, experiment=experiment), indent=2))


if __name__ == '__main__':
    main()
