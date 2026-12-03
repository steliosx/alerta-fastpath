"""Replay authenticated unchanged duplicates over one bandwidth-limited physical PostgreSQL stream."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, ExitStack
from hashlib import sha256
import json
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
import tempfile
from time import monotonic, sleep
from types import SimpleNamespace

import psycopg2
from psycopg2.extensions import make_dsn

from duplicate_history_trial import ARMS, BACKEND, BASE, CASES, CONF, prepare, route_packet, wire
from operator_shift import request, worker
from pool_matrix import ROOT, DB_PORT, command, db_url, matrix
from site_placement import delayed_pg_socket

APP = "5989e46670df64e9fc5a363a81be4c4d3c85d09a"
RTT_MS = 50
RATE = 128  # KiB/s per server-to-client stream; only one walreceiver is admitted.
PERIOD = 0.025
LIMIT = 90


def sql(cur, query, params=()):
    cur.execute(query, params)
    return cur.fetchone()


def connect(host, port, database, env):
    conn = psycopg2.connect(
        host=str(host),
        port=port,
        dbname=database,
        user=env["PGUSER"],
        password=env["PGPASSWORD"],
        sslmode="disable",
        connect_timeout=3,
        options="-c statement_timeout=10s",
    )
    conn.autocommit = True
    return conn


def lsn(value):
    high, low = value.split("/")
    return (int(high, 16) << 32) + int(low, 16)


def measure_link(lab, env, port):
    delays = {}
    times = []
    payload = 256 * 1024
    for name, host, endpoint in (("direct", lab, DB_PORT), ("shaped", "127.0.0.1", port)):
        with closing(connect(host, endpoint, "postgres", env)) as conn, conn.cursor() as cur:
            latencies = []
            for _ in range(7):
                then = monotonic()
                if sql(cur, "SELECT 1") != (1,):
                    raise RuntimeError("Link echo failed")
                latencies.append(1000 * (monotonic() - then))
            delays[name] = round(median(latencies), 3)
            if name == "shaped":
                for _ in range(2):
                    then = monotonic()
                    answer = sql(cur, "SELECT repeat('x',%s)", (payload,))[0]
                    duration = monotonic() - then
                    if len(answer) != payload:
                        raise RuntimeError("Calibration payload truncated")
                    times.append(round(duration, 6))
    rtt = delays["shaped"] - delays["direct"]
    rates = [round(payload / 1024 / (t - delays["shaped"] / 1000), 2) for t in times]
    if abs(rtt - RTT_MS) > 12 or any(abs(rate - RATE) > RATE * 0.15 for rate in rates):
        raise RuntimeError(
            f"Physical link calibration outside tolerance: RTT={rtt:.2f} ms, rates={rates} KiB/s"
        )
    return dict(median_echo_ms=delays, payload_bytes=payload, transfer_seconds=times, downstream_kib_s=rates)


@contextmanager
def standby(lab, env, cmd, port):
    data = lab / "replica"
    sockets = lab / "replica-sockets"
    sockets.mkdir()
    cmd(
        "pg_basebackup",
        "-h",
        lab,
        "-p",
        str(DB_PORT),
        "-U",
        env["PGUSER"],
        "-D",
        data,
        "--wal-method=stream",
        "--checkpoint=fast",
        "--no-password",
    )
    (data / "standby.signal").touch()
    conninfo = make_dsn(
        host="127.0.0.1",
        port=port,
        user=env["PGUSER"],
        password=env["PGPASSWORD"],
        application_name="dup_replay_b",
        sslmode="disable",
        options="-c wal_sender_timeout=0",
        connect_timeout=3,
    )
    with (data / "postgresql.auto.conf").open("a") as extra:
        extra.write("\nprimary_conninfo = '" + conninfo.replace("'", "''") + "'\n")
    cmd(
        "pg_ctl",
        "-D",
        data,
        "-l",
        lab / "replica.log",
        "-w",
        "-t",
        "60",
        "-o",
        f"-h '' -k {sockets} -p {DB_PORT} -c max_connections=32 -c shared_buffers=32MB "
        "-c wal_receiver_status_interval=1s -c wal_receiver_timeout=0",
        "start",
    )
    try:
        yield sockets
    finally:
        cmd("pg_ctl", "-D", data, "-m", "fast", "-w", "-t", "30", "stop")


def positions(primary, replica, start):
    inserted, flushed = sql(
        primary, "SELECT pg_current_wal_insert_lsn()::text,pg_current_wal_flush_lsn()::text"
    )
    received, replayed = sql(replica, "SELECT pg_last_wal_receive_lsn()::text,pg_last_wal_replay_lsn()::text")
    if not received or not replayed:
        raise RuntimeError("Standby has no WAL position")
    return dict(
        ms=round(1000 * (monotonic() - start), 3),
        inserted=inserted,
        flushed=flushed,
        received=received,
        replayed=replayed,
        receive_gap_bytes=max(0, lsn(flushed) - lsn(received)),
        replay_gap_bytes=max(0, lsn(flushed) - lsn(replayed)),
    )


def verify_roles(primary, replica, port):
    end = monotonic() + 60
    while monotonic() < end:
        writer = sql(
            primary,
            """SELECT pg_is_in_recovery(), current_setting('synchronous_commit'),
                     (SELECT count(*) FROM pg_stat_replication), (SELECT count(*) FROM pg_stat_replication
                      WHERE application_name='dup_replay_b' AND state='streaming' AND sync_state='async')""",
        )
        reader = sql(
            replica,
            """SELECT pg_is_in_recovery(),(SELECT count(*) FROM pg_stat_wal_receiver
                     WHERE status='streaming' AND sender_host='127.0.0.1' AND sender_port=%s)""",
            (port,),
        )
        if writer == (False, "on", 1, 1) and reader == (True, 1):
            return
        sleep(0.05)
    raise RuntimeError(f"Asynchronous primary and constrained standby route not admitted: {writer}, {reader}")


def wait_start(primary, replica):
    target = sql(primary, "SELECT pg_current_wal_insert_lsn()::text")[0]
    end = monotonic() + LIMIT
    while monotonic() < end:
        if sql(replica, "SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (target,)) == (True,):
            return
        sleep(PERIOD)
    raise RuntimeError(f"Standby failed to reach the pre-burst fence {target}")


def snapshot(cur, resource):
    cur.execute(
        """SELECT customer, id, duplicate_count, last_receive_id, cardinality(history),
                  encode(sha256(array_send(history)),'hex'),
                  encode(sha256(convert_to(row_to_json(a)::text,'UTF8')),'hex')
                  FROM alerts a WHERE resource=%s ORDER BY customer, id""",
        (resource,),
    )
    rows = cur.fetchall()
    if len(rows) != 2 or {row[0] for row in rows} != {"east", "west"}:
        raise RuntimeError("Expected exactly one alert per tenant")
    return {
        tenant: dict(
            id=ident,
            duplicate_count=count,
            last_receive_id=receipt,
            depth=depth,
            history_sha256=history_hash,
            row_sha256=row_hash,
        )
        for tenant, ident, count, receipt, depth, history_hash, row_hash in rows
    }


def burst(port, key, route, depth, count, before, history):
    receipts = []
    ms = []
    for i in range(count):
        path, packet = route_packet(route, depth, 10 + i)
        result, latency, _ = wire(port, key, path, packet)
        alert = result["alert"]
        if (
            alert["id"] != before["id"]
            or alert["customer"] != "east"
            or alert["resource"] != f"dedup-{route}-{depth}"
            or alert["duplicateCount"] != before["duplicate_count"] + 1 + i
            or alert["repeat"] is not True
            or alert["history"] != history
        ):
            raise RuntimeError(f"Incorrect duplicate response for {route}/{depth} receipt {i}")
        receipts.append(alert["lastReceiveId"])
        ms.append(latency)
    if None in receipts or len(set(receipts + [before["last_receive_id"]])) != count + 1:
        raise RuntimeError("HTTP receiver ID was missing or reused")
    return receipts, ms, monotonic()


def run_case(lab, env, api_key, east, west, arm, route, depth, database, replica_socket, relay_port, count):
    resource = f"dedup-{route}-{depth}"
    with ExitStack() as stack:
        primary = stack.enter_context(
            stack.enter_context(closing(connect(lab, DB_PORT, database, env))).cursor()
        )
        replica = stack.enter_context(
            stack.enter_context(closing(connect(replica_socket, DB_PORT, database, env))).cursor()
        )
        port = stack.enter_context(
            worker(lab, env, lab / arm, api_key, "serve-" + database, CONF, database=database)
        )
        verify_roles(primary, replica, relay_port)
        initial = snapshot(primary, resource)
        if set(initial) != {"east", "west"} or initial["east"]["depth"] != depth:
            raise RuntimeError("Expected one deep/shallow east target and a matching west decoy")
        target = "/alert/" + initial["east"]["id"]
        if (
            request(port, west, "GET", target)[0] != 404
            or request(port, east, "GET", "/alert/" + initial["west"]["id"])[0] != 404
        ):
            raise RuntimeError("A receiver key read the foreign tenant alert")
        path, packet = route_packet(route, depth, 1)
        primary.execute("CHECKPOINT")
        for _ in range(2):
            response, _, _ = wire(port, east, path, packet)
        history = response["alert"]["history"]
        wait_start(primary, replica)
        before = snapshot(primary, resource)
        if (
            before != snapshot(replica, resource)
            or before["east"]["duplicate_count"] != 2
            or len(history) != depth
            or before["west"] != initial["west"]
        ):
            raise RuntimeError("Warm target or replica failed initial reconciliation")
        start = monotonic()
        samples = [positions(primary, replica, start)]
        opening = samples[0]["inserted"]
        with ThreadPoolExecutor(max_workers=1) as thread:
            work = thread.submit(burst, port, east, route, depth, count, before["east"], history)
            deadline = start + LIMIT
            while not work.done():
                if monotonic() > deadline:
                    raise RuntimeError("Duplicate burst exceeded its deadline")
                samples.append(positions(primary, replica, start))
                sleep(PERIOD)
            receipts, latencies, accepted_at = work.result()
        # synchronous_commit=on makes the flush LSN after all HTTP 201 responses
        # a durable fence for those commits. Observe receive and apply separately.
        closing_insert, fence = sql(
            primary, "SELECT pg_current_wal_insert_lsn()::text,pg_current_wal_flush_lsn()::text"
        )
        accepted_ms = 1000 * (accepted_at - start)
        deadline = monotonic() + LIMIT
        while True:
            sample = positions(primary, replica, start)
            samples.append(sample)
            if min(lsn(sample[k]) for k in ("received", "replayed")) >= lsn(fence):
                break
            if monotonic() >= deadline:
                raise RuntimeError(f"Receiver did not reach the exact post-burst fence {fence}")
            sleep(PERIOD)
        final = snapshot(primary, resource)
        if (
            final != snapshot(replica, resource)
            or final["west"] != before["west"]
            or final["east"]["id"] != before["east"]["id"]
            or final["east"]["depth"] != depth
            or final["east"]["history_sha256"] != before["east"]["history_sha256"]
            or final["east"]["duplicate_count"] != count + before["east"]["duplicate_count"]
            or final["east"]["last_receive_id"] != receipts[-1]
        ):
            raise RuntimeError("Primary/standby tenant, receipt, duplicate count or history mismatch")
        verify_roles(primary, replica, relay_port)
        waits = {}
        for key in ("received", "replayed"):
            index = next(i for i, s in enumerate(samples) if lsn(s[key]) >= lsn(fence))
            low = samples[index - 1]["ms"] if index else 0.0
            waits[key] = [
                round(max(0, low - accepted_ms), 3),
                round(max(0, samples[index]["ms"] - accepted_ms), 3),
            ]
        return dict(
            arm=arm,
            receiver=route,
            depth=depth,
            confirmed_http201=count,
            primary_start_insert=opening,
            primary_end_insert=closing_insert,
            primary_flush_fence=fence,
            generated_wal_bytes=lsn(closing_insert) - lsn(opening),
            last_http_ms=round(accepted_ms, 3),
            peak_sampled_receive_gap_bytes=max(s["receive_gap_bytes"] for s in samples),
            peak_sampled_replay_gap_bytes=max(s["replay_gap_bytes"] for s in samples),
            fence_after_last_http_ms=waits,
            baseline_state=before,
            matched_final_state=final,
            tenant_denials=2,
            confirmed_receive_ids=receipts,
            http_ms=[round(v, 3) for v in latencies],
            wal_samples=samples,
        )


def exercise(lab, env, key, cmd, sql_shell, control, harness, args):
    app_change = subprocess.check_output(
        ["git", "-C", str(ROOT), "diff", "--name-only", control, APP, "--", "alerta"], text=True
    ).splitlines()
    app_drift = subprocess.check_output(["git", "-C", str(ROOT), "diff", APP, harness, "--", "alerta"])
    if app_change != [BACKEND] or app_drift:
        raise RuntimeError("Unexpected application revision in duplicate comparison")
    cases = [(arm, route, depth) for route, depth in CASES for arm in ARMS]
    if args.reverse:
        cases.reverse()
    east = prepare(lab, env, key, cmd, sql_shell, clone_names=())
    west = command(
        [
            str(Path(sys.executable).parent / "alertad"),
            "key",
            "--force",
            "--username",
            "bench@example.invalid",
            "--scope",
            "write:webhooks",
            "--scope",
            "read:alerts",
            "--customer",
            "west",
            "--duration",
            "3600",
        ],
        dict(env, DATABASE_URL=db_url("seed", lab), PYTHONPATH=str(lab / "baseline")),
        lab,
    )
    if not re.fullmatch("[A-Za-z0-9_-]{40}", west):
        raise RuntimeError("Could not provision the west control key")
    with worker(lab, env, lab / "baseline", key, "seed-tenant-controls", CONF, database="seed") as port:
        for route, depth in CASES:
            path, packet = route_packet(route, depth, 0)
            reply, _, _ = wire(port, west, path, packet)
            if reply["alert"]["customer"] != "west" or reply["alert"]["duplicateCount"] != 0:
                raise RuntimeError("West seed did not create its own canonical alert")
    for i in range(len(cases)):
        cmd("createdb", "-T", "seed", f"stream_{i}")
    with delayed_pg_socket(lab / f".s.PGSQL.{DB_PORT}", RTT_MS, downstream_kib_s=RATE) as port:
        calibration = measure_link(lab, env, port)
        with standby(lab, env, cmd, port) as replica_socket:
            results = [
                run_case(
                    lab,
                    env,
                    key,
                    east,
                    west,
                    arm,
                    route,
                    depth,
                    f"stream_{i}",
                    replica_socket,
                    port,
                    args.requests,
                )
                for i, (arm, route, depth) in enumerate(cases)
            ]
    return dict(
        schema=1,
        control=control,
        candidate=APP,
        fixture=harness,
        postgres=cmd("postgres", "--version"),
        reverse=args.reverse,
        requests_per_case=args.requests,
        warmup_per_case=2,
        downstream_kib_s=RATE,
        configured_rtt_ms=RTT_MS,
        sampling_interval_ms=1000 * PERIOD,
        calibration=calibration,
        async_streaming=True,
        physical_members=2,
        results=results,
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--disposable-local", required=True, action="store_true")
    p.add_argument("--requests", type=int, choices=(6, 64, 96), default=64)
    p.add_argument("--reverse", action="store_true")
    args = p.parse_args()
    with tempfile.TemporaryDirectory(prefix="fp-dreplay-") as directory:
        data = matrix(
            Path(directory),
            SimpleNamespace(rows=1000),
            baseline=BASE,
            experiment=lambda *values: exercise(*values, args),
        )
    print(json.dumps(data, indent=2))


if __name__ == "__main__":
    main()
