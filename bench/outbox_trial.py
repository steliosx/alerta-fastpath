"""Disposable PostgreSQL experiment for inline and outbox webhook delivery.

Run with python -m bench.outbox_trial --output result.json. The sink is a
second database connection in the private lab. No HTTP requests are sent.
"""
import argparse
import json
import math
import platform
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import sha256
from pathlib import Path

from fastpath_tests.test_pool_postgres import PgLab


SCHEMA = """
    CREATE SCHEMA outbox_lab;
    CREATE TABLE outbox_lab.receipts (
        tenant text NOT NULL, delivery_id text NOT NULL, payload text NOT NULL,
        PRIMARY KEY (tenant, delivery_id)
    );
    CREATE TABLE outbox_lab.outbox (
        tenant text NOT NULL, delivery_id text NOT NULL, payload text NOT NULL,
        attempt integer NOT NULL DEFAULT 0, due_at timestamptz NOT NULL DEFAULT now(),
        leased boolean NOT NULL DEFAULT false, delivered boolean NOT NULL DEFAULT false, PRIMARY KEY (tenant, delivery_id),
        FOREIGN KEY (tenant, delivery_id) REFERENCES outbox_lab.receipts
    );
    CREATE INDEX ready ON outbox_lab.outbox (tenant, due_at, delivery_id) WHERE NOT delivered;
    CREATE TABLE outbox_lab.effects (
        tenant text NOT NULL, delivery_id text NOT NULL, payload text NOT NULL,
        calls integer NOT NULL DEFAULT 1, PRIMARY KEY (tenant, delivery_id)
    );
"""


def admit(conn, tenant, delivery_id, payload, durable, *, abort=False):
    """Commit a synthetic application mutation and optional outbox event together."""
    with conn, conn.cursor() as cur:
        key = tenant, delivery_id
        cur.execute("""
            INSERT INTO outbox_lab.receipts VALUES (%s,%s,%s) ON CONFLICT DO NOTHING RETURNING delivery_id
        """, (*key, payload))
        if cur.fetchone() is None:
            cur.execute("SELECT payload FROM outbox_lab.receipts WHERE (tenant,delivery_id)=(%s,%s)", key)
            if cur.fetchone()[0] != payload:
                raise ValueError('delivery key reused for different payload')
            return False
        if durable:
            cur.execute("INSERT INTO outbox_lab.outbox(tenant,delivery_id,payload) VALUES (%s,%s,%s)", (*key, payload))
        if abort:
            raise RuntimeError('simulated abort before commit')
    return True


def claim(conn, tenant):
    with conn, conn.cursor() as cur:
        cur.execute("""
            WITH picked AS (
                SELECT delivery_id FROM outbox_lab.outbox
                WHERE tenant=%s AND NOT delivered AND due_at <= clock_timestamp()
                ORDER BY due_at,delivery_id LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox_lab.outbox o SET leased=true, attempt=attempt+1, due_at=clock_timestamp()+interval '15 seconds'
            FROM picked WHERE o.tenant=%s AND o.delivery_id=picked.delivery_id
            RETURNING o.tenant,o.delivery_id,o.payload,o.attempt
        """, (tenant, tenant))
        return cur.fetchone()


def finish(conn, job, *, retry=False):
    tenant, key, _, attempt = job
    with conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE outbox_lab.outbox SET leased=false, delivered=%s, due_at=clock_timestamp()+interval '1 second'
            WHERE tenant=%s AND delivery_id=%s AND attempt=%s AND leased AND due_at>clock_timestamp() AND NOT delivered
        """, (not retry, tenant, key, attempt))
        return cur.rowcount == 1


def receive(conn, tenant, key, payload, delay=0):
    """Idempotent fake receiver on a separate transaction and connection."""
    if delay:
        time.sleep(delay)
    with conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO outbox_lab.effects(tenant, delivery_id, payload) VALUES (%s,%s,%s)
            ON CONFLICT (tenant, delivery_id) DO UPDATE SET calls=effects.calls+1
                WHERE effects.payload=excluded.payload RETURNING calls
        """, (tenant, key, payload))
        row = cur.fetchone()
        if row is None:
            raise ValueError('receiver key reused for different payload')
        return row[0]


def force_due(conn, job):
    # Fault injection advances only this fixture's lease/retry deadline.
    with conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE outbox_lab.outbox SET due_at=clock_timestamp() WHERE tenant=%s AND delivery_id=%s
        """, job[:2])


def verify_faults(lab):
    key = 'same-receipt-id'
    with closing(lab.connect('a')) as sender, closing(lab.connect('a')) as sink:
        # A failed inline HTTP call (or crash after the application commits) has
        # no durable unperformed work to recover. Duplicate ingress is deduped.
        assert admit(sender, 'inline-crash', key, 'data', False)
        assert not admit(sender, 'inline-crash', key, 'data', False)
        assert claim(sender, 'inline-crash') is None
        assert lab.query('a', "SELECT count(*) FROM outbox_lab.effects WHERE tenant='inline-crash'") == [(0,)]

        try:
            admit(sender, 'precommit', key, 'data', True, abort=True)
        except RuntimeError as exc:
            assert str(exc) == 'simulated abort before commit'
        else:
            raise AssertionError('fault injection did not fire')
        for table in ('receipts', 'outbox'):
            assert lab.query('a', f"SELECT count(*) FROM outbox_lab.{table} WHERE tenant='precommit'") == [(0,)]

        assert admit(sender, 'east', key, 'east-data', True)
        assert not admit(sender, 'east', key, 'east-data', True)
        try:
            admit(sender, 'east', key, 'different', True)
        except ValueError:
            pass
        else:
            raise AssertionError('conflicting payload accepted')
        assert admit(sender, 'west', key, 'west-data', True)
        assert claim(sender, 'unrelated') is None
        first = claim(sender, 'east')
        assert first == ('east', key, 'east-data', 1)
        assert claim(sender, 'east') is None
        # Definite failure before delivery: keep pending with bounded backoff.
        assert finish(sender, first, retry=True)
        assert not finish(sender, first)
        assert claim(sender, 'east') is None
        force_due(sender, first)
        second = claim(sender, 'east')
        assert second[-1] == 2
        assert receive(sink, *second[:3]) == 1
        # Receiver committed; worker died before ACK. Expire the lease, redeliver,
        # and reject an old worker's late ACK using the attempt as a fence.
        force_due(sender, second)
        third = claim(sender, 'east')
        assert third[-1] == 3
        assert not finish(sender, second)
        assert receive(sink, *third[:3]) == 2
        assert finish(sender, third)
        assert claim(sender, 'east') is None
        west = claim(sender, 'west')
        assert west == ('west', key, 'west-data', 1)
        assert receive(sink, *west[:3]) == 1 and finish(sender, west)
        assert lab.query('a', "SELECT tenant,payload,calls FROM outbox_lab.effects ORDER BY tenant") == [
            ('east', 'east-data', 2), ('west', 'west-data', 1)]
    return {'rolled_back_receipts': 0, 'rolled_back_outbox_rows': 0, 'inline_crash_pending': 0,
            'inline_crash_effects': 0, 'durable_replay_attempts': 3, 'receiver_calls_after_ack_gap': 2,
            'unique_effects_after_ack_gap': 1, 'tenant_collision_isolated': True,
            'conflicting_payload_rejected': True, 'superseded_ack_rejected': True}


def summary(values):
    values = sorted(values)
    return {'count': len(values), 'p50_ms': round(values[math.ceil(.5 * len(values)) - 1], 3),
            'p95_ms': round(values[math.ceil(.95 * len(values)) - 1], 3)}


def trial(lab, durable, events, clients, delay):
    tenant = 'durable' if durable else 'inline'
    local = threading.local()
    admitted, visible = [], []
    starts = {}
    with ExitStack() as cleanup:
        resources = []
        resource_lock = threading.Lock()

        def prepare():
            # Distinct transactions model the remote endpoint's independent commit.
            sender = lab.connect('a')
            try:
                sink = lab.connect('a')
            except BaseException:
                sender.close()
                raise
            local.sender, local.sink = sender, sink
            with resource_lock:
                resources.extend((sender, sink))

        def close_connections():
            for conn in resources:
                conn.close()

        cleanup.callback(close_connections)

        def submit(i):
            key = f'event-{i:05d}'
            start = time.perf_counter()
            starts[key] = start
            assert admit(local.sender, tenant, key, key, durable)
            if not durable:
                assert receive(local.sink, tenant, key, key, delay) == 1
            elapsed = 1000 * (time.perf_counter() - start)
            admitted.append(elapsed)
            if not durable:
                visible.append(elapsed)

        def drain():
            for _ in range(events + 1):
                job = claim(local.sender, tenant)
                if job is None:
                    return
                assert receive(local.sink, *job[:3], delay) == 1
                visible.append(1000 * (time.perf_counter() - starts[job[1]]))
                assert finish(local.sender, job)
            raise AssertionError('drain exceeded its event budget')

        with ThreadPoolExecutor(max_workers=clients, initializer=prepare) as threads:
            # Exclude connection bootstrapping from measurement in both arms.
            barrier = threading.Barrier(clients)
            list(threads.map(lambda i: barrier.wait(timeout=5), range(clients)))
            start = time.perf_counter()
            list(threads.map(submit, range(events)))
            accepted = time.perf_counter()
            if durable:
                list(threads.map(lambda i: drain(), range(clients)))
            ended = time.perf_counter()

        assert len(visible) == len(admitted) == events
        assert lab.query('a', 'SELECT count(*),sum(calls) FROM outbox_lab.effects WHERE tenant=%s', (tenant,)) == [(events, events)]
        assert lab.query('a', 'SELECT count(*) FROM outbox_lab.outbox WHERE tenant=%s AND NOT delivered', (tenant,)) == [(0,)]
        return {'admission': summary(admitted), 'visible_at_sink': summary(visible),
                'admission_per_s': round(events / (accepted - start), 2),
                'delivered_per_s_including_drain': round(events / (ended - start), 2), 'unique_effects': events}


def main():
    if not __debug__:
        raise RuntimeError('Correctness gates require Python without -O.')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--events', type=int, default=64, choices=range(8, 129), metavar='8..128')
    parser.add_argument('--clients', type=int, default=4, choices=range(1, 9), metavar='1..8')
    parser.add_argument('--sink-delay-ms', type=int, default=3, choices=range(0, 51), metavar='0..50')
    parser.add_argument('--reverse', action='store_true')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    source = Path(__file__).resolve()
    with ExitStack() as cleanup:
        class Resources:
            addCleanup = staticmethod(cleanup.callback)
        lab = PgLab(Resources())
        with closing(lab.connect('a')) as conn, conn.cursor() as cur:
            cur.execute(SCHEMA)
            conn.commit()
        order = [True, False] if args.reverse else [False, True]
        result = {'source_sha256': sha256(source.read_bytes()).hexdigest(),
                  'git_head': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=source.parents[1], text=True).strip(),
                  'python': platform.python_version(), 'postgres': lab.query('a', 'SHOW server_version')[0][0],
                  'clients': args.clients, 'events_per_arm': args.events, 'sink_delay_ms': args.sink_delay_ms,
                  'method': 'private PostgreSQL transactional model, separate idempotent synthetic sink; enqueue then drain',
                  'faults': verify_faults(lab), 'arms': {}}
        for durable in order:
            result['arms']['outbox' if durable else 'inline'] = trial(lab, durable, args.events, args.clients, args.sink_delay_ms / 1000)
        args.output.write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    main()
