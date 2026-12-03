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

from pool_matrix import ROOT, daemon, db_url, matrix, transport, wait_ready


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
        with lab_api(source, lab, env, key, db_url('sample', lab)) as port:
            script = 'operator_recovery.cjs' if args.recovery else 'operator_browser.cjs'
            result = subprocess.run(
                ['node', str(ROOT / 'bench' / script)],
                input=json.dumps(dict(port=port, key=key, rows=args.rows)),
                env=dict(os.environ, CHROMIUM_PATH=browser), capture_output=True,
                text=True, timeout=110, check=False,
            )
            if result.returncode:
                # The harness only reports sanitized step names and failure types.
                raise RuntimeError(result.stderr.strip() or 'Chromium check failed')
            measurements = json.loads(result.stdout)
        if args.recovery:
            persisted = int(sql('sample', "SELECT count(*) FROM alerts WHERE status='ack'"))
            if persisted != 1:
                raise RuntimeError('Recovery fixture must contain exactly one persisted acknowledgement')
            measurements['persisted_ack_rows'] = persisted
        return dict(source=head, working_tree=args.working_tree, rows=args.rows, postgres=cmd('postgres', '--version'),
                    **measurements)

    with tempfile.TemporaryDirectory(prefix='fp-desk-') as directory:
        print(json.dumps(matrix(Path(directory), args, experiment=experiment), indent=2))


if __name__ == '__main__':
    main()
