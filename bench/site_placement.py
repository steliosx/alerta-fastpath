"""Place HTTP or libpq across a synthetic WAN, using one private PostgreSQL writer."""

import argparse
import asyncio
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading

from operator_browser import lab_api
from pool_matrix import DB_PORT, db_url, matrix


@contextmanager
def delayed_pg_socket(socket_path, rtt_ms, *, downstream_kib_s=None):
    """Delay bytes equally in each direction. Bound buffering without serializing delay per packet."""
    if downstream_kib_s is not None and downstream_kib_s <= 0:
        raise ValueError('The downstream bandwidth must be positive')
    loop = asyncio.new_event_loop()
    ready = threading.Event()
    port = []
    tasks = set()
    stop = None

    async def pipe(reader, writer, rate=None):
        pending = asyncio.Queue(maxsize=64)

        async def receive():
            available = 0.0
            while True:
                data = await reader.read(4096 if rate else 65536)
                # Pipeline the fixed propagation delay and serialize bytes on
                # the capped direction. Time spent above the cap earns no credit.
                available = max(available, loop.time() + rtt_ms / 2000)
                if rate:
                    available += len(data) / (1024 * rate)
                await pending.put((available, data))
                if not data:
                    return

        task = asyncio.create_task(receive())
        try:
            while True:
                when, data = await pending.get()
                await asyncio.sleep(max(0, when - loop.time()))
                if not data:
                    if writer.can_write_eof():
                        writer.write_eof()
                    return
                writer.write(data)
                await writer.drain()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def forward(reader, writer):
        current = asyncio.current_task()
        tasks.add(current)
        upstream = None
        directions = []
        try:
            if isinstance(socket_path, tuple):
                db_reader, upstream = await asyncio.open_connection(*socket_path)
            else:
                db_reader, upstream = await asyncio.open_unix_connection(str(socket_path))
            directions = [asyncio.create_task(pipe(reader, upstream)), asyncio.create_task(pipe(db_reader, writer, downstream_kib_s))]
            await asyncio.gather(*directions)
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            for task in directions:
                task.cancel()
            await asyncio.gather(*directions, return_exceptions=True)
            writer.close()
            if upstream is not None:
                upstream.close()
            tasks.discard(current)

    async def serve():
        nonlocal stop
        stop = asyncio.Event()
        server = await asyncio.start_server(forward, '127.0.0.1', 0)
        port.append(server.sockets[0].getsockname()[1])
        async with server:
            ready.set()
            await stop.wait()
            server.close()
            active = list(tasks)
            for task in active:
                task.cancel()
            await asyncio.gather(*active, return_exceptions=True)

    def run():
        try:
            loop.run_until_complete(serve())
        finally:
            ready.set()
            loop.close()

    thread = threading.Thread(target=run, name='lab-sql-relay', daemon=True)
    thread.start()
    if not ready.wait(5) or not port:
        raise RuntimeError('Disposable SQL relay did not start')
    try:
        yield port[0]
    finally:
        loop.call_soon_threadsafe(stop.set)
        thread.join(5)
        if thread.is_alive():
            raise RuntimeError('Disposable SQL relay did not stop')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--disposable-local', action='store_true', required=True)
    parser.add_argument('--rows', type=int, choices=(1000, 100000), default=1000)
    args = parser.parse_args()
    browser = shutil.which(os.environ.get('CHROMIUM_PATH', 'chromium'))
    if not browser or not shutil.which('node'):
        parser.error('Chromium, Node.js and playwright-core are required.')

    def experiment(lab, env, key, cmd, sql, baseline, source):
        checkout = lab / 'candidate'
        with (lab / 'conf.py').open('a') as conf:
            conf.write('\nFASTPATH_OPERATOR_CONSOLE = True\nAUTO_REFRESH_INTERVAL = 60000\n')

        def measure(url, api_rtt, sql_rtt):
            cmd('createdb', '-T', 'seed', 'sample')
            try:
                with lab_api(checkout, lab, env, key, url) as port:
                    res = subprocess.run(['node', str(Path(__file__).with_name('operator_placement.cjs'))],
                        input=json.dumps(dict(port=port, key=key, rtt=api_rtt)), text=True, capture_output=True,
                        env=dict(os.environ, CHROMIUM_PATH=browser), timeout=65)
                    if res.returncode:
                        raise RuntimeError(res.stderr.strip() or 'Browser placement trial failed')
                    result = json.loads(res.stdout)
                persisted = int(sql('sample', "SELECT count(*) FROM alerts WHERE status='ack'"))
                if persisted != len(result['samples']):
                    raise RuntimeError('Placement write count differs from persisted acknowledgements')
                return dict(http_rtt_ms=api_rtt, sql_rtt_ms=sql_rtt, persisted=persisted, **result)
            finally:
                cmd('dropdb', '--force', 'sample')

        results = [measure(db_url('sample', lab), 0, 0)]
        for rtt in (10, 50, 100):
            # Alternate order to distribute cold-host effects. Each deployment is ready
            # before sign-in. CDP shapes the browser leg; the TCP relay shapes libpq.
            def via_http():
                return measure(db_url('sample', lab), rtt, 0)

            def via_sql():
                with delayed_pg_socket(lab / f'.s.PGSQL.{DB_PORT}', rtt) as port:
                    return measure(f'postgresql://127.0.0.1:{port}/sample?sslmode=disable', 0, rtt)
            for trial in ((via_sql, via_http) if rtt == 50 else (via_http, via_sql)):
                results.append(trial())
        return dict(source=source, postgres=cmd('postgres', '--version'), rows=args.rows,
                    profiles=results, method='Private single writer, local HTTP and SQL; synthetic WAN on one leg per profile.')

    with tempfile.TemporaryDirectory(prefix='fp-sites-') as directory:
        print(json.dumps(matrix(Path(directory), args, experiment=experiment), indent=2))


if __name__ == '__main__':
    main()
