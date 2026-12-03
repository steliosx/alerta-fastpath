"""Compare native and PgBouncer desk ACKs across two real Patroni switchovers per arm."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from hashlib import sha256
from http.client import HTTPException
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from threading import Event
import time

import psycopg2

from ha_topology import ROOT, SITES, USER, Topology, http, until
from operator_shift import distribution
from pool_matrix import row_id

CUTOVER_LIMIT = 400  # unique IDs per site per direction, with bounded pacing
OTHER = {"a": "b", "b": "a"}


@dataclass
class Attempt:
    id: str
    desk: str
    sent_ms: float
    put_status: int | None = None
    put_ms: float | None = None
    accepted: bool = False
    get_status: int | None = None
    confirmed: bool = False
    total_ms: float | None = None
    put_app: str | None = None
    get_app: str | None = None
    transport_error: str | None = None


def elapsed(t):
    return round((time.monotonic() - t) * 1000, 3)


def ack(lab, site, key, ident, zero):
    result = Attempt(ident, site, elapsed(zero))
    start = time.monotonic()
    port = lab.ports[site, "desk"]
    auth = "Key " + key
    route = "/alert/" + ident
    try:
        status, body, result.put_app = http(port, "PUT", route + "/action",
                                             {"action": "ack", "text": "desk-" + ident}, auth, lab.args.desk_timeout)
        result.put_ms = elapsed(start)
        result.put_status = status
        result.accepted = status == 200 and body is not None and body.get("status") == "ok"
        if result.accepted:
            status, body, result.get_app = http(port, "GET", route, auth=auth, timeout=lab.args.desk_timeout)
            result.get_status = status
            alert = (body or {}).get("alert", {})
            result.confirmed = (status == 200 and alert.get("id") == ident
                                and alert.get("status") == "ack" and alert.get("customer") == "west")
    except (OSError, HTTPException) as exc:
        result.transport_error = type(exc).__name__
    result.total_ms = elapsed(start)
    return result


def routed(attempt, leader):
    return (attempt.confirmed and all(app and app.startswith(leader + "-") for app in
                                      (attempt.put_app, attempt.get_app)))


def latency(attempts):
    groups = {}
    for site in SITES:
        entries = [entry for entry in attempts if entry.desk == site]
        times = distribution([entry.total_ms / 1000 for entry in entries if entry.confirmed])
        if times["n"] < 100:
            times.pop("p99", None)
        if times["n"] < 20:
            times.pop("p95", None)
        groups[site] = dict(attempts=len(entries), accepted=sum(entry.accepted for entry in entries),
                            confirmed_latency_ms=times,
                            put_status=dict(Counter(str(entry.put_status) for entry in entries)))
    return groups


def accounting(attempts, rows):
    """Reconcile all acknowledged responses, ambiguous results and exact history independently."""
    received = {ident: (customer, status, effects, total) for ident, customer, status, effects, total in rows}
    result = {"attempted": len(attempts), "accepted": 0, "confirmed": 0, "accepted_lost_ids": [],
              "invalid_ids": [], "uncertain_applied_ids": [], "uncertain_untouched_ids": []}
    for entry in attempts:
        value = received.get(entry.id)
        applied = value == ("west", "ack", 1, 2)
        untouched = value == ("west", "open", 0, 1)
        result["confirmed"] += entry.confirmed
        result["accepted"] += entry.accepted
        if entry.accepted and not applied:
            result["accepted_lost_ids"].append(entry.id)
        if not applied and not untouched:
            result["invalid_ids"].append(entry.id)
        elif not entry.accepted:
            result["uncertain_applied_ids" if applied else "uncertain_untouched_ids"].append(entry.id)
    return result


def stored_desk_effects(lab, site, attempts):
    return lab.sql(site, """SELECT id,customer,status,
        (SELECT count(*) FROM unnest(history) h WHERE h.type='ack' AND h.status='ack' AND h.id=a.id
           AND h.text='desk-'||a.id AND h."user"=%s),cardinality(history)
        FROM alerts a WHERE id=ANY(%s) ORDER BY id""", (USER, [entry.id for entry in attempts]))


def reconcile(lab, site, attempts):
    return accounting(attempts, stored_desk_effects(lab, site, attempts))


def observer(lab, stop):
    observations = []
    start = time.monotonic()
    while not stop.is_set():
        for site in SITES:
            item = {"at_ms": elapsed(start), "site": site}
            try:
                recovery, sessions = lab.sql(site, """SELECT pg_is_in_recovery(),
                    (SELECT count(*) FROM pg_stat_activity WHERE usename='fp_app')""", db="postgres")[0]
                item.update(in_recovery=recovery, app_backends=sessions)
                if not recovery:
                    rows = lab.sql(site, """SELECT application_name,state,sync_state,
                        pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn)::bigint,
                        (extract(epoch FROM replay_lag)*1000)::float8 FROM pg_stat_replication""", db="postgres")
                    item["wal"] = [dict(replica=name, state=state, sync=sync, behind_bytes=lag, replay_lag_ms=ms)
                                   for name, state, sync, lag, ms in rows]
            except psycopg2.Error as exc:
                item["observer_error"] = exc.pgcode or type(exc).__name__
            observations.append(item)
        stop.wait(.25)
    return observations


def observer_summary(observations, site):
    writer = [item for item in observations if item["site"] == site and item.get("in_recovery") is False]
    links = [link for item in writer for link in item.get("wal", []) if link["state"] == "streaming"]
    byte_samples = [link["behind_bytes"] for link in links if link["behind_bytes"] is not None]
    time_samples = [link["replay_lag_ms"] for link in links if link["replay_lag_ms"] is not None]
    return {"writer_samples": len(writer), "max_observed_app_backends": max(
        (item["app_backends"] for item in writer), default=None),
        "streaming_lag_byte_samples": len(byte_samples), "max_observed_replay_gap_bytes": max(byte_samples, default=None),
        "streaming_lag_time_samples": len(time_samples), "max_reported_replay_lag_ms": max(time_samples, default=None)}


def wait_pair(lab, leader):
    follower = OTHER[leader]

    def streaming():
        if not (lab.role(leader, "primary") and lab.role(follower, "replica")):
            return False
        a = lab.sql(leader, """SELECT pg_is_in_recovery(),substring(pg_walfile_name(pg_current_wal_lsn()),1,8),
            application_name,state,sync_state FROM pg_stat_replication""", db="postgres")
        if len(a) != 1 or (a[0][0], *a[0][2:]) != (False, follower, "streaming", "async"):
            return False
        return a[0][1] if lab.sql(follower, "SELECT pg_is_in_recovery()", db="postgres") == [(True,)] else False
    return until(streaming, f"{leader} writer and {follower} asynchronous streaming standby", 75, lab.procs)


def wait_replay(lab, leader):
    lsn = lab.sql(leader, "SELECT pg_current_wal_lsn()::text")[0][0]
    until(lambda: lab.sql(OTHER[leader], "SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (lsn,)) == [(True,)],
          "replica replay of observer fence", 45, lab.procs)
    return lsn


def http_path_samples(lab, leader):
    # The same database-free handler separates HTTP forwarding from API and SQL cost.
    measured = {}
    for label, port in (("direct_app", lab.ports[leader, "app1"]), ("writer_site_ingress", lab.ports[leader, "desk"]),
                        ("remote_ingress", lab.ports[OTHER[leader], "desk"])):
        samples = []
        for _ in range(3):
            start = time.monotonic()
            status, _, instance = http(port, "GET", "/_lab_ready", timeout=lab.args.desk_timeout)
            if status != 200 or not (instance or "").startswith(leader + "-"):
                raise RuntimeError("HTTP calibration failed to identify the writer site")
            samples.append(elapsed(start))
        measured[label] = samples
    return measured


def check_tenant(lab, key, east, leader):
    def expected(site):
        status, _, instance = http(lab.ports[site, "desk"], "GET", "/alert/" + east, auth="Key " + key)
        return status == 404 and (instance or "").startswith(leader + "-")
    for site in SITES:
        until(lambda: expected(site), f"tenant-isolated ingress {site} through writer site {leader}", 30, lab.procs)


def switch(lab, leader, following, key, first_id, zero, action=ack):
    start = time.monotonic()
    trigger_ms = elapsed(zero)

    def desk(site, start_ix):
        attempts = []
        for i in range(CUTOVER_LIMIT):
            entry = action(lab, site, key, row_id(start_ix + i), zero)
            attempts.append(entry)
            if routed(entry, following):
                break
            if time.monotonic() - start >= 80:
                break
            time.sleep(.15)
        return attempts

    with ThreadPoolExecutor(3) as threads:
        transition = threads.submit(http, lab.ports[leader, "rest"], "POST", "/switchover",
                                    {"leader": leader, "candidate": following}, lab.rest_auth, 75)
        jobs = [threads.submit(desk, site, first_id + i * CUTOVER_LIMIT) for i, site in enumerate(SITES)]
        status, _, _ = transition.result()
        if status not in (200, 202):
            raise RuntimeError(f"Patroni {leader} to {following} switchover returned HTTP {status}")
        samples = [sample for job in jobs for sample in job.result()]
    timeline = wait_pair(lab, following)
    restored = {}
    for site in SITES:
        hits = [row for row in samples if row.desk == site and routed(row, following)]
        restored[site] = None if not hits else round(hits[0].sent_ms + hits[0].total_ms - trigger_ms, 3)
    return {"from": leader, "to": following, "requested_ms": trigger_ms, "patroni_http": status,
            "timeline_after": timeline, "first_confirmed_from_new_primary_ms": restored,
            "desk": latency(samples), "samples": [asdict(item) for item in samples]}, samples


def run_arm(lab, arm, samples_per_desk):
    row_count = 1 + 6 * samples_per_desk + 4 * CUTOVER_LIMIT
    next_id = 1
    with ExitStack() as services:
        calibration = lab.start_cluster(services)
        key = lab.start_apps(services, arm, row_count)
        leader = "a"
        initial = wait_pair(lab, leader)
        report = dict(arm=arm, configured_app_backend_budget=4, calibration_median_ms=calibration,
                      initial_timeline=initial, initial_voters=lab.voters(), steady=[], switchovers=[])
        report["postgres"] = lab.sql("a", "SHOW server_version")[0][0]
        report["role_connection_limit"] = lab.sql("a", "SELECT rolconnlimit FROM pg_roles WHERE rolname='fp_app'")[0][0]
        all_attempts = []
        zero = time.monotonic()
        with ThreadPoolExecutor(3) as threads:
            stop = Event()
            watcher = threads.submit(observer, lab, stop)
            try:
                for direction in range(3):
                    check_tenant(lab, key, row_id(row_count), leader)
                    path_samples = http_path_samples(lab, leader)
                    def steady(site, offset):
                        return [ack(lab, site, key, row_id(offset + i), zero) for i in range(samples_per_desk)]
                    desks = [threads.submit(steady, site, next_id + j * samples_per_desk) for j, site in enumerate(SITES)]
                    healthy = [item for desk in desks for item in desk.result()]
                    next_id += 2 * samples_per_desk
                    all_attempts.extend(healthy)
                    report["steady"].append(dict(leader=leader, desk=latency(healthy), http_probe_ms=path_samples,
                        correct_route=all(routed(item, leader) for item in healthy),
                        samples=[asdict(item) for item in healthy]))
                    if direction == 2:
                        break
                    result, across = switch(lab, leader, OTHER[leader], key, next_id, zero)
                    leader = OTHER[leader]
                    next_id += 2 * CUTOVER_LIMIT
                    all_attempts.extend(across)
                    result["replay_fence_lsn"] = wait_replay(lab, leader)
                    result["recovery"] = {s: reconcile(lab, s, all_attempts) for s in SITES}
                    report["switchovers"].append(result)
            finally:
                stop.set()
            report["observations"] = watcher.result()
        report["observed_writer"] = {s: observer_summary(report["observations"], s) for s in SITES}
        report["final_fence_lsn"] = wait_replay(lab, leader)
        report["final_recovery"] = {site: reconcile(lab, site, all_attempts) for site in SITES}
        report["final_voters"] = lab.voters()
        report["untouched_other_tenant"] = all(lab.sql(s, "SELECT customer,status,cardinality(history) "
            "FROM alerts WHERE id=%s", (row_id(row_count),)) == [("east", "open", 1)] for s in SITES)
        report["verdict"] = verdict(report)
        return report


def verdict(report):
    checks = []
    previous = report["initial_timeline"]
    for s in report["switchovers"]:
        checks += [all(n is not None for n in s["first_confirmed_from_new_primary_ms"].values()),
                   int(s["timeline_after"], 16) > int(previous, 16),
                   all(entry["accepted"] or entry["put_status"] is None or entry["put_status"] >= 500
                       for entry in s["samples"])]
        previous = s["timeline_after"]
    checks += [all(s["correct_route"] for s in report["steady"]), report["role_connection_limit"] == 4,
               report["initial_voters"] == report["final_voters"] == ["a", "b", "c"], report["untouched_other_tenant"]]
    for results in [s["recovery"] for s in report["switchovers"]] + [report["final_recovery"]]:
        checks += [results["a"] == results["b"],
                   all(not item["accepted_lost_ids"] and not item["invalid_ids"] for item in results.values())]
    for leader in SITES:
        obs = [o for o in report["observations"] if o["site"] == leader and o.get("in_recovery") is False]
        checks += [any(any(w["state"] == "streaming" and w["sync"] == "async" and w["behind_bytes"] is not None
                           for w in o.get("wal", [])) for o in obs),
                   bool(obs) and max(o["app_backends"] for o in obs) <= 4]
    return "PASS" if all(checks) else "FAIL"


def add_lab_options(p):
    p.add_argument("--disposable-local", required=True, action="store_true")
    p.add_argument("--pg-bin", type=Path, default=os.environ.get("FASTPATH_PG_BINDIR"))
    for name in ("patroni", "etcd", "haproxy", "pgbouncer"):
        p.add_argument("--" + name, default=shutil.which(name))
    p.add_argument("--rtt-ms", type=int, default=50)
    p.add_argument("--app-probe", choices=("keep-alive", "close"), default="keep-alive",
                   help="Wire format for the real /management/gtg readiness request")
    p.add_argument("--app-check-ms", type=int, default=2000, help="Application readiness interval per HAProxy")
    p.add_argument("--desk-timeout", type=int, default=10, help="Client timeout per HTTP operation in seconds")
    p.add_argument("--private-logs", type=Path, help="New private directory for daemon logs when diagnosis is needed")


def prepare_lab(p, args, *, need_pgbouncer=True):
    if not 0 <= args.rtt_ms <= 150:
        p.error("rtt-ms must be 0..150")
    if not (250 <= args.app_check_ms <= 10000 and 1 <= args.desk_timeout <= 15):
        p.error("app-check-ms must be 250..10000 and desk-timeout 1..15")
    if not args.pg_bin or not (args.pg_bin / "postgres").is_file():
        p.error("supply the PostgreSQL server binary directory with --pg-bin")
    args.pg_bin = args.pg_bin.resolve()
    for name in ("patroni", "etcd", "haproxy", "pgbouncer"):
        if name == "pgbouncer" and not need_pgbouncer:
            continue
        value = getattr(args, name)
        exe = shutil.which(value) if value else None
        if not exe:
            p.error(f"supply executable --{name}")
        setattr(args, name, str(Path(exe).absolute()))
    if subprocess.check_output(["git", "-C", str(ROOT), "status", "--porcelain", "--", "alerta"]).strip():
        p.error("the application source under alerta must match the recorded commit")
    logs = args.private_logs
    if logs:
        logs.mkdir(mode=0o700, exist_ok=False)
    return logs


def main():
    p = argparse.ArgumentParser(description=__doc__)
    add_lab_options(p)
    p.add_argument("--samples", type=int, default=24, help="Healthy ACKs per desk in each of A, B, A")
    p.add_argument("--order", choices=("native-first", "pgbouncer-first"), default="native-first")
    args = p.parse_args()
    if not 1 <= args.samples <= 1000:
        p.error("samples must be 1..1000")
    logs = prepare_lab(p, args)
    version = lambda exe, *flags: subprocess.check_output([str(exe), *flags], text=True,
                                                           stderr=subprocess.STDOUT, timeout=10).splitlines()[0]
    output = dict(started_utc=datetime.now(timezone.utc).isoformat(), source=version("git", "-C", str(ROOT), "rev-parse", "HEAD"),
                  worktree_modified=bool(subprocess.check_output(["git", "-C", str(ROOT), "status", "--porcelain"]).strip()),
                  fixture_sha256={name: sha256(Path(__file__).with_name(name).read_bytes()).hexdigest() for name in
                                  ("ha_capacity.py", "ha_topology.py", "site_placement.py", "pool_matrix.py",
                                   "operator_shift.py", "operator_browser.py", "duplicate_ingest.py")},
                  injected_rtt_ms=args.rtt_ms, samples_per_desk=args.samples, app_check_ms=args.app_check_ms,
                  role_check_ms=500, app_probe=args.app_probe, app_readiness_path="/management/gtg",
                  desk_http_timeout_seconds=args.desk_timeout,
                  versions={"etcd": version(args.etcd, "--version"), "patroni": version(args.patroni, "--version"),
                            "haproxy": version(args.haproxy, "-v"), "pgbouncer": version(args.pgbouncer, "-V")},
                  arms=[])
    for arm in (("native", "pgbouncer") if args.order == "native-first" else ("pgbouncer", "native")):
        with tempfile.TemporaryDirectory(prefix="fp-ha-") as directory:
            path = Path(directory)
            try:
                output["arms"].append(run_arm(Topology(path, args), arm, args.samples))
            finally:
                if logs:
                    for file in path.glob("*.log"):
                        shutil.copyfile(file, logs / (arm + "-" + file.name))
    print(json.dumps(output, indent=2))
    return 0 if all(arm["verdict"] == "PASS" for arm in output["arms"]) else 1


if __name__ == "__main__":
    sys.exit(main())
