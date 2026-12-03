"""One disposable deterministic asynchronous WAL-link cut followed by loss of the original writer."""

import argparse
from base64 import b64encode, b64decode
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
from threading import Event
import time

from ha_capacity import Attempt, ack, check_tenant, elapsed, reconcile, routed, wait_pair, wait_replay
from ha_topology import HOST, ROOT, SITES, Topology, http, until
from pool_matrix import row_id

RECOVERY_WINDOW = 65
MAX_TRIES = 100


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class LossTopology(Topology):
    def __init__(self, directory, args):
        super().__init__(directory, args)
        self.handles = {}
        self.wal_stacks = {}

    def run(self, stack, name, argv, env=None):
        self.handles[name] = super().run(stack, name, argv, env)

    def wal_relay(self, stack, site):
        relay_stack = stack.enter_context(ExitStack())
        self.wal_stacks[site] = relay_stack
        return super().wal_relay(relay_stack, site)

    def crash(self, name):
        proc = self.handles[name]
        require(proc.poll() is None, f"{name} already stopped before injection")
        proc.kill()
        require(proc.wait(timeout=3) == -signal.SIGKILL, f"{name} did not exit on the injected SIGKILL")
        self.procs.remove(proc)


@contextmanager
def private_postmaster(lab):
    """Pin the process underlying the actual SQL connection before signalling anything."""
    pid, path, _, port, *_ = (lab.root / "pg-a" / "postmaster.pid").read_text().splitlines()
    directory = (lab.root / "pg-a").resolve()
    require(Path(path).resolve() == directory and port == str(lab.ports["a", "pg"]), "Unexpected postmaster identity")
    fd = os.pidfd_open(int(pid))
    try:
        require(Path(f"/proc/{pid}/exe").samefile(lab.args.pg_bin / "postgres")
                and Path(f"/proc/{pid}").stat().st_uid == os.getuid(), "Unexpected postmaster executable or owner")
        require(lab.sql("a", "SELECT current_setting('data_directory'), inet_server_port(), pg_is_in_recovery()")
                == [(str(directory), int(port), False)], "Private writer SQL identity mismatch")
        yield fd
    finally:
        os.close(fd)


def closed_port(port):
    with socket.socket() as sock:
        sock.settimeout(.5)
        try:
            sock.connect((HOST, port))
        except ConnectionRefusedError:
            return True
        return False


def fence(lab, fd, zero):
    # No switchover/demotion REST call. Remove the control processes and abruptly shut down only
    # the pinned old postmaster. B normally races for the old leader's DCS lease after ttl expiry.
    lab.crash("patroni-a")
    lab.crash("etcd-a")
    watcher = select.poll()
    watcher.register(fd, select.POLLIN)
    if not watcher.poll(0):
        signal.pidfd_send_signal(fd, signal.SIGQUIT)
    require(watcher.poll(5000), "Original private postmaster did not exit")
    require(all(closed_port(lab.ports["a", port]) for port in ("pg", "rest", "dcs")),
            "Old writer/control listeners did not close")
    # Enforce a witnessed ordering; a delayed observer is inconclusive and fails the trial.
    require(lab.sql("b", "SELECT pg_is_in_recovery()") == [(True,)],
            "Could not witness B still in recovery after all original writer handles exited")
    return dict(old_supervisor_exited=True, old_dcs_member_exited=True, old_postmaster_exited=True,
                old_listeners_closed=True, survivor_still_in_recovery_ms=elapsed(zero))


def dcs_witness(lab):
    key = b64encode(f"/service/{lab.scope}/leader".encode()).decode()
    views = {}
    ids = []
    for site in ("b", "c"):
        port = lab.ports[site, "dcs"]
        status, data, _ = http(port, "POST", "/v3/kv/range", {"key": key, "serializable": False})
        if status != 200 or not data or len(data.get("kvs", ())) != 1:
            return False
        if b64decode(data["kvs"][0]["value"]) != b"b":
            return False
        header = data["header"]
        ids.append((header["cluster_id"], header["member_id"]))
        views[site] = dict(leader="b", revision=int(header["revision"]))
    return views if ids[0][0] == ids[1][0] and ids[0][1] != ids[1][1] else False


def lsn_number(text):
    high, low = text.split("/")
    return (int(high, 16) << 32) + int(low, 16)


def wal(lab):
    leader = lab.sql("a", """SELECT pg_current_wal_flush_lsn()::text,
        (SELECT count(*) FROM pg_stat_replication WHERE application_name='b'), current_setting('synchronous_commit'),
        current_setting('synchronous_standby_names')""")[0]
    replica = lab.sql("b", """SELECT pg_is_in_recovery(), pg_last_wal_receive_lsn()::text,
        pg_last_wal_replay_lsn()::text, (SELECT flushed_lsn::text FROM pg_stat_wal_receiver)""")[0]
    require(replica[0] and replica[1] and replica[2], "Missing standby flush/replay evidence")
    return dict(writer_flush=leader[0], senders_to_b=leader[1], observer_synchronous_commit=leader[2],
                synchronous_standby_names=leader[3], replica_receive_flushed=replica[1],
                replica_replay=replica[2], active_receiver_flush=replica[3])


def gap_bytes(cut, last):
    # pg_last_wal_receive_lsn() is the last streamed WAL position synced to disk, even disconnected.
    require(cut["senders_to_b"] == last["senders_to_b"] == 0, "WAL sender still present after cut")
    require(cut["replica_receive_flushed"] == last["replica_receive_flushed"], "Replica flush moved during cut")
    require(lsn_number(cut["writer_flush"]) >= lsn_number(cut["replica_receive_flushed"]),
            "Inconsistent WAL position at cut")
    growth = lsn_number(last["writer_flush"]) - lsn_number(cut["writer_flush"])
    require(growth > 0, "Writer durable WAL did not advance during cut")
    return lsn_number(last["writer_flush"]) - lsn_number(last["replica_receive_flushed"])


def fingerprint(lab, site, ident):
    rows = lab.sql(site, "SELECT row_to_json(a)::text FROM alerts a WHERE id=%s AND customer='east'", (ident,))
    require(len(rows) == 1, "Expected exactly one sentinel row")
    return sha256(rows[0][0].encode()).hexdigest()


def unread_reply(lab, key, ident, zero):
    # Hold the client socket without reading it, then discard it after an independent DB observer
    # sees the transaction. This is scripted reply loss, distinct from spontaneous cutover errors.
    result = Attempt(ident, "a", elapsed(zero), transport_error="scripted_unread_reply")
    conn = HTTPConnection(HOST, lab.ports["a", "desk"], timeout=lab.args.desk_timeout)
    try:
        conn.request("PUT", "/alert/" + ident + "/action",
                     json.dumps({"action": "ack", "text": "desk-" + ident}),
                     {"Authorization": "Key " + key, "Content-Type": "application/json"})
        until(lambda: reconcile(lab, "a", [result])["uncertain_applied_ids"] == [ident],
              "unread reply's exact history on original writer", 6, lab.procs)
    finally:
        conn.close()
    result.total_ms = elapsed(zero) - result.sent_ms
    return result


def recovery_client(lab, site, key, zero, stop):
    attempts = []
    first = 100 if site == "a" else 300
    for index in range(MAX_TRIES):
        if stop.is_set() or time.monotonic() - zero > RECOVERY_WINDOW:
            break
        entry = ack(lab, site, key, row_id(first + index), zero)
        attempts.append(entry)
        if routed(entry, "b"):
            break
        stop.wait(.75)
    return attempts


def receipts(lab, site, entries):
    require(len({x.id for x in entries}) == len(entries), "Repeated fixture ID invalidates accounting")
    result = reconcile(lab, site, entries)
    result["put_http_status"] = dict(Counter(str(x.put_status) for x in entries))
    result["ambiguous_no_put_response_ids"] = [x.id for x in entries if x.put_status is None]
    result["non_success_put_response_ids"] = [x.id for x in entries if x.put_status is not None and not x.accepted]
    result["returned_200_ok_ids"] = [x.id for x in entries if x.accepted]
    require(not result["invalid_ids"], "Missing row, incorrect tenant/status, unexpected history or wrong actor")
    return result


def recovery_time(entries):
    good = [entry for entry in entries if routed(entry, "b")]
    require(good, "Desk did not confirm a correctly routed ACK and read on B")
    return round(good[0].sent_ms + good[0].total_ms, 3)


def promoted_timeline(lab, original):
    # Patroni can acquire its lease and answer /primary while PostgreSQL is completing recovery.
    sql = """SELECT CASE WHEN NOT pg_is_in_recovery() THEN
             substring(pg_walfile_name(pg_current_wal_lsn()),1,8) END"""
    timeline = lab.sql("b", sql)[0][0]
    return timeline if timeline and int(timeline, 16) > int(original, 16) else False


def exercise(lab, stack, report):
    report["calibration_ms"] = lab.start_cluster(stack)
    key = lab.start_apps(stack, lab.args.arm, 1000)
    timeline = wait_pair(lab, "a")
    east = row_id(1000)
    check_tenant(lab, key, east, "a")
    setup = time.monotonic()
    healthy = [ack(lab, site, key, row_id(i), setup) for i, site in enumerate(SITES, 1)]
    require(all(routed(x, "a") for x in healthy), "Both desks must first ACK and read through A")
    report["replicated_baseline_lsn"] = wait_replay(lab, "a")
    report["healthy_before_cut"] = receipts(lab, "b", healthy)
    require(not report["healthy_before_cut"]["accepted_lost_ids"], "Healthy baseline not live on B")
    original = fingerprint(lab, "a", east)
    require(fingerprint(lab, "b", east) == original, "Tenant sentinel had not replicated")
    fd = stack.enter_context(private_postmaster(lab))
    report["streaming_before"] = wal(lab)
    cut_time = time.monotonic()
    lab.wal_stacks["a"].close()
    def disconnected():
        return (lab.sql("a", "SELECT count(*) FROM pg_stat_replication WHERE application_name='b'") == [(0,)]
                and lab.sql("b", "SELECT count(*) FROM pg_stat_wal_receiver WHERE status='streaming'") == [(0,)])
    until(disconnected, "both ends of the closed A-to-B WAL stream", 6, lab.procs)
    report["after_cut"] = wal(lab)
    marked = ack(lab, "b", key, row_id(3), cut_time)
    require(routed(marked, "a"), "No confirmed pre-failure 200 ACK available during the WAL gap")
    unknown = unread_reply(lab, key, row_id(4), cut_time)
    markers = [marked, unknown]
    report["gap_write_attempts_since_cut_ms"] = [asdict(x) for x in markers]
    report["on_old_writer"] = receipts(lab, "a", markers)
    require(not report["on_old_writer"]["accepted_lost_ids"]
            and report["on_old_writer"]["uncertain_applied_ids"] == [unknown.id], "Gap writes did not reach A")
    report["on_standby_before_fence"] = receipts(lab, "b", markers)
    require(report["on_standby_before_fence"]["accepted_lost_ids"] == [marked.id]
            and report["on_standby_before_fence"]["uncertain_untouched_ids"] == [unknown.id],
            "Expected isolated standby to retain both exact seed rows")
    report["before_fence"] = wal(lab)
    report["durable_wal_gap_bytes_before_fence"] = gap_bytes(report["after_cut"], report["before_fence"])
    report["link_cut_to_loss_trigger_ms"] = elapsed(cut_time)

    zero = time.monotonic()
    stop = Event()
    with ThreadPoolExecutor(max_workers=2) as pool:
        desks = {site: pool.submit(recovery_client, lab, site, key, zero, stop) for site in SITES}
        try:
            report["fencing"] = fence(lab, fd, zero)
            until(lambda: lab.role("b", "primary"), "automatic promotion with A offline", 55, lab.procs)
            report["patroni_primary_observed_ms"] = elapsed(zero)
            promoted = until(lambda: promoted_timeline(lab, timeline), "new PostgreSQL writer timeline", 10, lab.procs)
            report["writable_sql_observed_ms"] = elapsed(zero)
            report["quorum"] = until(lambda: dcs_witness(lab), "linearizable B & witness views", 6, lab.procs)
            report["primary_timelines"] = [timeline, promoted]
            attempts = {site: future.result() for site, future in desks.items()}
        finally:
            stop.set()
    report["cutover_attempts_since_loss_ms"] = {site: [asdict(x) for x in entries] for site, entries in attempts.items()}
    report["first_correct_put_and_read_ms"] = {site: recovery_time(entries) for site, entries in attempts.items()}
    report["on_new_writer"] = receipts(lab, "b", markers)
    require(report["on_new_writer"]["accepted_lost_ids"] == [marked.id]
            and report["on_new_writer"]["uncertain_untouched_ids"] == [unknown.id],
            "Expected loss of the confirmed and deliberately unread write on the promoted timeline")
    require(not receipts(lab, "b", healthy)["accepted_lost_ids"], "Replicated baseline changed after promotion")
    cutover = [x for values in attempts.values() for x in values]
    report["cutover_receipts"] = receipts(lab, "b", cutover)
    for x in cutover:
        if x.accepted and x.put_app and x.put_app.startswith("b-"):
            require(x.id not in report["cutover_receipts"]["accepted_lost_ids"], "B lost its own ACK")
    check_tenant(lab, key, east, "b")
    require(fingerprint(lab, "b", east) == original, "Other tenant's complete row changed")
    require(all(closed_port(lab.ports["a", port]) for port in ("pg", "rest", "dcs")),
            "Original control plane or PostgreSQL listener reappeared")
    report["total_returned_200_lost_ids"] = (report["on_new_writer"]["accepted_lost_ids"]
                                             + report["cutover_receipts"]["accepted_lost_ids"])
    report.update(other_tenant_unchanged_and_hidden_at_both_desks=True, demonstrated_returned_200_loss=True)


def main(*, experiment=exercise, topology=LossTopology, success="DEMONSTRATED_ASYNC_ACK_LOSS"):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable-local", action="store_true", required=True)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--arm", choices=("native", "pgbouncer"), default="native")
    parser.add_argument("--rtt-ms", type=int, default=40)
    parser.add_argument("--app-probe", choices=("keep-alive", "close"), default="keep-alive")
    parser.add_argument("--private-logs", type=Path, help="New private directory for diagnostic logs")
    for name in ("etcd", "patroni", "haproxy", "pgbouncer"):
        parser.add_argument("--" + name, default=shutil.which(name))
    args = parser.parse_args()
    if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal") or not Path("/proc/self").is_dir():
        parser.error("this isolated postmaster identity check needs Linux pidfds and procfs")
    if not 0 <= args.rtt_ms <= 100:
        parser.error("--rtt-ms must be 0..100")
    args.app_check_ms, args.desk_timeout = 2000, 3
    args.pg_bin = args.pg_bin.resolve()
    if not (args.pg_bin / "postgres").is_file():
        parser.error("supply a PostgreSQL server binary directory")
    tools = ("etcd", "patroni", "haproxy") + (("pgbouncer",) if args.arm == "pgbouncer" else ())
    for name in tools:
        candidate = getattr(args, name)
        path = shutil.which(candidate) if candidate else None
        if not path:
            parser.error(f"supply an executable --{name}")
        setattr(args, name, str(Path(path).absolute()))
    if subprocess.check_output(["git", "-C", str(ROOT), "status", "--porcelain", "--", "alerta", "bench"]):
        parser.error("use a clean committed application and fixture")
    logs = args.private_logs
    if logs:
        logs.mkdir(mode=0o700, exist_ok=False)
    report = dict(verdict="INCOMPLETE", started_utc=datetime.now(timezone.utc).isoformat(),
                  source=subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip(),
                  arm=args.arm, injected_rtt_ms=args.rtt_ms, rows=1000, app_probe=args.app_probe,
                  procedure="disconnect_WAL_then_original_writer_and_local_DCS_loss", max_trial_seconds=240)
    version_commands = {"postgres": [args.pg_bin / "postgres", "--version"], "etcd": [args.etcd, "--version"],
                        "patroni": [args.patroni, "--version"], "haproxy": [args.haproxy, "-v"],
                        "gunicorn": [Path(sys.executable).parent / "gunicorn", "--version"]}
    if args.arm == "pgbouncer":
        version_commands["pgbouncer"] = [args.pgbouncer, "-V"]
    report["versions"] = {name: subprocess.check_output(argv, text=True, stderr=subprocess.STDOUT,
                                                         timeout=5).splitlines()[0]
                          for name, argv in version_commands.items()}

    def interrupt(_signal, _frame):
        raise InterruptedError("Trial interrupted or deadline elapsed")
    old_signals = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGTERM, signal.SIGALRM)}
    try:
        with tempfile.TemporaryDirectory(prefix="fp-loss-") as directory:
            path = Path(directory)
            try:
                with ExitStack() as stack:
                    signal.alarm(240)
                    try:
                        experiment(topology(path, args), stack, report)
                    finally:
                        signal.alarm(0)
            finally:
                if logs:
                    for file in path.glob("*.log"):
                        shutil.copyfile(file, logs / file.name)
        report["verdict"] = success
    except (Exception, KeyboardInterrupt) as exc:
        report["error_type"] = type(exc).__name__
        if isinstance(exc, (RuntimeError, InterruptedError)):
            report["error"] = str(exc)
    finally:
        for sig, previous in old_signals.items():
            signal.signal(sig, previous)
        report["finished_utc"] = datetime.now(timezone.utc).isoformat()
        print(json.dumps(report, indent=2))
    return 0 if report["verdict"] == success else 1


if __name__ == "__main__":
    sys.exit(main())
