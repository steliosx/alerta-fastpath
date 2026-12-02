"""Run a two-desk Chromium check against a private, seeded PostgreSQL/Gunicorn instance."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile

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


def check_recovery(sql, target, decoy):
    ack_rows = int(sql('sample', "SELECT count(*) FROM alerts WHERE status = 'ack'"))
    target_history = int(sql('sample', f"""
        SELECT count(*)
        FROM alerts a CROSS JOIN LATERAL unnest(a.history) h
        WHERE a.id = '{target}' AND a.customer = 'west' AND a.status = 'ack' AND cardinality(a.history) = 1
          AND h.id = a.id AND h.status = 'ack' AND h.type = 'ack' AND h."user" = '{DESK_USERS[0]}'
    """))
    if ack_rows != 1 or target_history != 1:
        raise RuntimeError('Expected only the target to be acknowledged with one action by the first desk')
    unchanged = int(sql('sample', f"""
        SELECT count(*) FROM alerts a JOIN recovery_decoy d ON a.id = d.id
        WHERE a.id = '{decoy}' AND a.customer = 'east' AND a.status = 'open' AND to_jsonb(a) = to_jsonb(d)
    """))
    if unchanged != 1:
        raise RuntimeError('The foreign-tenant decoy changed during recovery')
    return dict(persisted_ack_rows=ack_rows, target_ack_history_entries=target_history, unchanged_foreign_decoys=unchanged)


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
    parser.add_argument('--recovery', action='store_true', help='Run search cancellation and ambiguous write checks')
    args = parser.parse_args()
    browser = shutil.which(os.environ.get('CHROMIUM_PATH', 'chromium'))
    if not browser or not shutil.which('node'):
        parser.error('Install Chromium, Node.js and playwright-core first.')

    def experiment(lab, env, key, cmd, sql, baseline, head):
        source = ROOT if args.working_tree else lab / 'candidate'
        if not (source / 'alerta/views/operator.py').is_file():
            raise RuntimeError('The selected source has no operator console.')
        with (lab / 'conf.py').open('a') as conf:
            conf.write('\nFASTPATH_OPERATOR_CONSOLE = True\nAUTO_REFRESH_INTERVAL = 700\n')
            if args.recovery:
                conf.write('CUSTOMER_VIEWS = True\n')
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
        if args.recovery:
            inputs.update(prepare_recovery(lab, env, source, sql, args.rows))
        with lab_api(source, lab, env, inputs['key'], db_url('sample', lab)) as port:
            script = 'operator_recovery.cjs' if args.recovery else 'operator_browser.cjs'
            result = subprocess.run(
                ['node', str(ROOT / 'bench' / script)],
                input=json.dumps(dict(port=port, **inputs)),
                env=dict(os.environ, CHROMIUM_PATH=browser), capture_output=True,
                text=True, timeout=110, check=False,
            )
            if result.returncode:
                # The harness only reports sanitized step names and failure types.
                raise RuntimeError(result.stderr.strip() or 'Chromium check failed')
            measurements = json.loads(result.stdout)
        if args.recovery:
            measurements.update(check_recovery(sql, inputs['targetId'], inputs['decoyId']))
        return dict(source=head, working_tree=args.working_tree, rows=args.rows, postgres=cmd('postgres', '--version'),
                    **measurements)

    with tempfile.TemporaryDirectory(prefix='fp-desk-') as directory:
        print(json.dumps(matrix(Path(directory), args, experiment=experiment), indent=2))


if __name__ == '__main__':
    main()
