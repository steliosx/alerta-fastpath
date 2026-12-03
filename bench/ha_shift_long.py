"""Three real hours of operator and sender traffic across two planned Patroni switches."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict
from datetime import datetime, timezone
from hashlib import sha256
from http.client import HTTPException
import json
import math
from pathlib import Path
from statistics import median
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
from threading import Event, Lock
import time

import psycopg2

from ha_capacity import (
    CUTOVER_LIMIT,
    ack,
    accounting,
    add_lab_options,
    check_tenant,
    elapsed,
    http_path_samples,
    prepare_lab,
    stored_desk_effects,
    routed,
    switch,
    wait_pair,
    wait_replay,
)
from ha_sender_burst import Delivery, EVENT, PATH, PROFILE, make_receipt, receipt_ledger, run_send
from ha_topology import ROOT, SITES, Topology, http, until
from pool_matrix import row_id

APP = "b8bd741adaecc9a5a2874ee0d7c83933a8f73173"
HEALTH = "/management/gtg"
PHASES = ("A1", "A-to-B", "B", "B-to-A", "A2")
STORE = """SELECT id,customer,resource,value,text,duplicate_count,last_receive_id,cardinality(history)
           FROM alerts WHERE event=%s ORDER BY id"""


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class Journal:
    def __init__(self, path):
        self.file = path.open("x")
        self.lock = Lock()

    def record(self, kind, **fields):
        with self.lock:
            print(
                json.dumps(dict(kind=kind, utc=utc(), **fields), separators=(",", ":")),
                file=self.file,
                flush=True,
            )

    def close(self):
        self.file.close()


def phase_of(start, end, cuts):
    phase = 0
    for change in cuts:
        if end < change["requested_ms"]:
            break
        if start <= change["settled_ms"]:
            return PHASES[phase + 1]
        phase += 2
    return PHASES[phase]


def summarize(rows):
    good = [r["ms"] for r in rows if r["ok"]]
    return dict(
        attempts=len(rows),
        ok=len(good),
        errors=len(rows) - len(good),
        status=dict(Counter(str(r["status"]) for r in rows)),
        p50_ok_ms=round(median(good), 3) if good else None,
        p95_ok_ms=round(sorted(good)[math.ceil(0.95 * len(good)) - 1], 3) if len(good) >= 20 else None,
    )


def scoped_read(lab, site, tenant, key, route, zero):
    start = time.monotonic()
    group = "alerts" if route == "queue" else "history"
    result = dict(op=route, site=site, tenant=tenant, start_ms=elapsed(zero), status=None, ok=False, app=None)
    try:
        status, data, app = http(
            lab.ports[site, "desk"],
            "GET",
            "/alerts/" + route + "?page-size=10",
            auth="Key " + key,
            timeout=lab.args.desk_timeout,
        )
        records = (data or {}).get(group, [])
        result.update(status=status, app=app)
        if status == 200:
            if (
                data.get("status") != "ok"
                or not 0 < len(records) <= 10
                or any(r.get("customer") != tenant or not r.get("id") for r in records)
            ):
                raise ValueError(f"Incorrect {route} visibility or result at {site}")
            result["ok"] = True
            result["row_count"] = len(records)
    except (OSError, HTTPException) as exc:
        result["error"] = type(exc).__name__
    result.update(ms=elapsed(start), end_ms=elapsed(zero))
    return result


def observe(lab, zero):
    snapshot = dict(at_ms=elapsed(zero), sites={}, readiness={})
    for site in SITES:
        info = {}
        try:
            recovery, clients, limit = lab.sql(
                site,
                """SELECT pg_is_in_recovery(),
                (SELECT count(*) FROM pg_stat_activity WHERE usename='fp_app'),
                (SELECT rolconnlimit FROM pg_roles WHERE rolname='fp_app')""",
                db="postgres",
            )[0]
            info.update(in_recovery=recovery, app_connections=clients, role_limit=limit)
            if not recovery:
                info["replicas"] = [
                    dict(site=r[0], state=r[1], sync=r[2], replay_gap_bytes=r[3])
                    for r in lab.sql(
                        site,
                        """SELECT application_name,state,sync_state,
                    pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn)::bigint FROM pg_stat_replication""",
                        db="postgres",
                    )
                ]
        except psycopg2.Error as exc:
            info["error"] = exc.pgcode or type(exc).__name__
        snapshot["sites"][site] = info
        for slot in ("app1", "app2"):
            try:
                code, _, ident = http(lab.ports[site, slot], "GET", HEALTH, timeout=lab.args.desk_timeout)
                snapshot["readiness"][site + "-" + slot] = dict(status=code, instance=ident)
            except (OSError, HTTPException) as exc:
                snapshot["readiness"][site + "-" + slot] = dict(error=type(exc).__name__)
    snapshot["end_ms"] = elapsed(zero)
    return snapshot


def paced(zero, duration, interval, offset, stop, work):
    """Skip elapsed opportunities. Never run a burst to catch up after a blocked request."""
    completed = skipped = 0
    count = max(0, math.ceil((duration - offset) / interval))
    due = 0
    while due < count and not stop.is_set():
        at = zero + offset + due * interval
        if stop.wait(max(0, at - time.monotonic())) or time.monotonic() >= zero + duration:
            break
        work(due)
        completed += 1
        following = max(due + 1, math.ceil((time.monotonic() - zero - offset) / interval))
        skipped += max(0, min(following, count) - due - 1)
        due = following
    return dict(scheduled=count, completed=completed, skipped=skipped, unstarted=count - completed - skipped)


def export_app(lab):
    dst = lab / "application"
    dst.mkdir()
    archive = lab / "app.tar"
    with archive.open("wb") as output:
        subprocess.run(["git", "-C", ROOT, "archive", APP, "alerta"], stdout=output, check=True)
    with tarfile.open(archive) as stream:
        stream.extractall(dst, filter="data")
    return dst


def snapshot_ledger(lab, leader, desks, deliveries, decoy, journal):
    fence = wait_replay(lab, leader)
    all_rows = {s: lab.sql(s, STORE, (EVENT,)) for s in SITES}
    copies = {s: receipt_ledger(deliveries, rows) for s, rows in all_rows.items()}
    desk_rows = {s: stored_desk_effects(lab, s, desks) for s in SITES}
    acks = {s: accounting(desks, rows) for s, rows in desk_rows.items()}
    for table, by_site in (("desk_acks", desk_rows), ("sender_receipts", all_rows)):
        for site, rows in by_site.items():
            for i in range(0, len(rows), 100):
                journal.record("replayed_rows", lane=table, site=site, offset=i, rows=rows[i : i + 100])
    decoys = {
        s: lab.sql(s, "SELECT customer,status,cardinality(history) FROM alerts WHERE id=%s", (decoy,))
        for s in SITES
    }
    return dict(
        replay_fence=fence,
        desk_acks=acks,
        senders=copies,
        sender_rows_sha256={
            s: sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()
            for s, rows in all_rows.items()
        },
        observed_stored_receipts=len(all_rows[leader]),
        same_sender_rows=all_rows["a"] == all_rows["b"],
        same_desk_rows=desk_rows["a"] == desk_rows["b"],
        decoy=decoys,
    )


def report_phases(events, snapshots, cuts):
    ret = {}
    for name in PHASES:
        leader = "b" if name == "B" else "a" if name in ("A1", "A2") else None
        selected = [e for e in events if phase_of(e["start_ms"], e["end_ms"], cuts) == name]
        obs = [o for o in snapshots if phase_of(o["at_ms"], o["end_ms"], cuts) == name]
        channels = {
            site: {
                op: summarize([e for e in selected if e["site"] == site and e["op"] == op])
                for op in ("ack", "queue", "history", "sender")
            }
            for site in SITES
        }
        bad_routes = [
            e
            for e in selected
            if e["ok"] and leader and e["app"] != leader + ("-app2" if e["op"] == "sender" else "-app1")
        ]
        totals = [
            sum(site["app_connections"] for site in o["sites"].values())
            for o in obs
            if all("app_connections" in s for s in o["sites"].values())
        ]
        ready = Counter()
        for o in obs:
            for worker, outcome in o["readiness"].items():
                ready[
                    "ok" if outcome.get("status") == 200 and outcome.get("instance") == worker else "unready"
                ] += 1
        streaming = [
            r["replay_gap_bytes"]
            for o in obs
            for r in o["sites"].get(leader, {}).get("replicas", [])
            if r["sync"] == "async" and r["state"] == "streaming" and r["replay_gap_bytes"] is not None
        ]
        ret[name] = dict(
            channels=channels,
            successful_wrong_routes=len(bad_routes),
            observations=len(obs),
            sampled_total_connections_max=max(totals, default=None),
            worker_probes=dict(ready),
            async_streaming_samples=len(streaming),
            max_replay_gap_bytes=max(streaming, default=None),
        )
    return ret


def run(directory, args, journal):
    duration = args.seconds
    short = duration != 10800
    desk_period, sender_period, sample_period = (2, 3, 4) if short else (30, 45, 30)
    key_duration = max(3600, duration + 1200)
    lab = Topology(
        directory,
        args,
        reserve_workers=True,
        inbound_profile=PROFILE,
        application_root=export_app(directory),
        key_duration=key_duration,
    )
    max_per_site = math.ceil(duration / desk_period) + 2
    cut_start = 1 + 2 * max_per_site
    decoy_number = cut_start + 4 * CUTOVER_LIMIT
    decoy = row_id(decoy_number)
    with ExitStack() as services:
        calibration = lab.start_cluster(services)
        key = lab.start_apps(services, "native", decoy_number)
        voters = lab.voters()
        timeline = wait_pair(lab, "a")
        check_tenant(lab, key, decoy, "a")
        for site in SITES:

            def ready_sender():
                status, _, ident = http(
                    lab.ports[site, "desk"],
                    "POST",
                    PATH,
                    {},
                    "Key " + lab.sender_keys["east"],
                    args.desk_timeout,
                )
                return status in (400, 422) and ident == "a-app2"

            until(ready_sender, "reserved authenticated sender ingress " + site, 30, lab.procs)
        boot_paths = http_path_samples(lab, "a")
        postgres = lab.sql("a", "SHOW server_version")[0][0]
        versions = {
            name: subprocess.check_output(
                [getattr(args, name), flag], text=True, stderr=subprocess.STDOUT, timeout=5
            ).splitlines()[0]
            for name, flag in (("etcd", "--version"), ("patroni", "--version"), ("haproxy", "-v"))
        }
        zero = time.monotonic()
        start_utc = utc()
        journal.record(
            "workload_start",
            configured_seconds=duration,
            calibration_ms=calibration,
            postgres=postgres,
            initial_timeline=timeline,
            voters=voters,
            application=APP,
            initial_http_paths_ms=boot_paths,
        )
        stop = Event()
        desks, deliveries, events, samples, cuts = [], [], [], [], []
        timeline_chain = [timeline]

        def register(event):
            events.append(event)
            journal.record("request", **event)

        def desk_traffic(site, index):
            tenant = "west" if site == "a" else "east"
            for route in ("queue", "history"):
                register(scoped_read(lab, site, tenant, lab.sender_keys[tenant], route, zero))
            ident = row_id(1 + (site == "b") * max_per_site + index)
            record = ack(lab, site, key, ident, zero)
            desks.append(record)
            journal.record("desk_receipt", **asdict(record))
            register(
                dict(
                    op="ack",
                    site=site,
                    start_ms=record.sent_ms,
                    end_ms=record.sent_ms + record.total_ms,
                    tenant="west",
                    status=record.put_status,
                    app=record.get_app,
                    ok=record.confirmed,
                    ms=record.total_ms,
                    put_app=record.put_app,
                    accepted=record.accepted,
                    get_status=record.get_status,
                )
            )

        def sender_traffic(index):
            for number in (2 * index, 2 * index + 1):
                receipt = make_receipt(number, datetime.now(timezone.utc))
                for copy in range(2 if number % 4 == 0 else 1):
                    delivery = Delivery(receipt, copy, elapsed(zero))
                    run_send(lab, delivery, zero, allowed_sites=SITES)
                    deliveries.append(delivery)
                    journal.record("sender_receipt", **asdict(delivery))
                    register(
                        dict(
                            op="sender",
                            site=receipt.site,
                            tenant=receipt.tenant,
                            start_ms=delivery.dispatch_ms,
                            end_ms=delivery.finished_ms,
                            ms=round(delivery.finished_ms - delivery.dispatch_ms, 3),
                            status=delivery.http_status,
                            app=delivery.app,
                            ok=delivery.state == "accepted",
                        )
                    )

        def monitor(_):
            sample = observe(lab, zero)
            samples.append(sample)
            journal.record("health", **sample)

        def pause_until(at, jobs):
            while time.monotonic() < zero + at:
                for job in jobs.values():
                    if job.done():
                        job.result()
                if any(p.poll() is not None for p in lab.procs):
                    raise RuntimeError("An owned lab daemon exited during the shift")
                time.sleep(min(2, max(0, zero + at - time.monotonic())))

        with ThreadPoolExecutor(4) as workers:
            jobs = {
                "desk-" + site: workers.submit(
                    paced,
                    zero,
                    duration,
                    desk_period,
                    0.15 if site == "a" else 0.65,
                    stop,
                    lambda i, s=site: desk_traffic(s, i),
                )
                for site in SITES
            }
            jobs["sender"] = workers.submit(paced, zero, duration, sender_period, 1.2, stop, sender_traffic)
            jobs["health"] = workers.submit(paced, zero, duration, sample_period, 0, stop, monitor)
            try:
                for step, when in enumerate((duration / 3, 2 * duration / 3, duration)):
                    while time.monotonic() < zero + when:
                        pause_until(min(when, time.monotonic() - zero + (30 if short else 600)), jobs)
                        progress = dict(
                            elapsed_ms=elapsed(zero),
                            requests=len(events),
                            sender_copies=len(deliveries),
                            desk_acks=len(desks),
                            health_snapshots=len(samples),
                        )
                        journal.record("progress", **progress)
                        print("HA_SHIFT_PROGRESS " + json.dumps(progress), file=sys.stderr, flush=True)
                    if step == 2:
                        break
                    leader, following = SITES if step == 0 else tuple(reversed(SITES))
                    journal.record(
                        "switch_requested", leader=leader, following=following, at_ms=elapsed(zero)
                    )
                    cut, probes = switch(
                        lab, leader, following, key, cut_start + step * 2 * CUTOVER_LIMIT, zero
                    )
                    desks.extend(probes)
                    for probe in probes:
                        journal.record("cutover_desk_receipt", **asdict(probe))
                    check_tenant(lab, key, decoy, following)
                    cut.update(
                        replay_fence=wait_replay(lab, following),
                        voters=lab.voters(),
                        http_paths_ms=http_path_samples(lab, following),
                        settled_ms=elapsed(zero),
                    )
                    timeline_chain.append(cut["timeline_after"])
                    cuts.append(cut)
                    journal.record("switch_complete", **cut)
            finally:
                stop.set()
            pace = {name: job.result() for name, job in jobs.items()}
        active_seconds = elapsed(zero) / 1000
        ledger = snapshot_ledger(lab, "a", desks, deliveries, decoy, journal)
        final_timeline = wait_pair(lab, "a")
        final_voters = lab.voters()
        check_tenant(lab, key, decoy, "a")
        epochs = report_phases(events, samples, cuts)
        steady = [epochs[name] for name in ("A1", "B", "A2")]
        checked = [e for phase in steady for bysite in phase["channels"].values() for e in bysite.values()]
        results = ledger["desk_acks"]
        sends = ledger["senders"]
        healthy_budget = all(0 < (p["sampled_total_connections_max"] or 0) <= 4 for p in steady)
        unexpected = [
            e
            for e in events
            if not e["ok"]
            and e["status"] is not None
            and e["status"] < 500
            and not (
                e["op"] == "ack" and e["accepted"] and (e["get_status"] is None or e["get_status"] >= 500)
            )
        ]
        complete_budgets = [
            sum(s["app_connections"] for s in o["sites"].values())
            for o in samples
            if all("app_connections" in s for s in o["sites"].values())
        ]
        probe_results = [i for c in cuts for i in c["samples"]]
        invalid_probes = [
            i
            for i in probe_results
            if not i["accepted"] and i["put_status"] is not None and i["put_status"] < 500
        ]
        checks = dict(
            wall_time=duration <= active_seconds <= duration + 60,
            three_voters=voters == final_voters == ["a", "b", "c"]
            and all(c["voters"] == voters for c in cuts),
            timelines=len(set(timeline_chain)) == 3
            and all(int(a, 16) < int(b, 16) for a, b in zip(timeline_chain, timeline_chain[1:]))
            and final_timeline == timeline_chain[-1],
            steady_roles=all(
                p["successful_wrong_routes"] == 0 and p["async_streaming_samples"] for p in steady
            ),
            all_steady_work_correct=all(v["attempts"] > 0 and v["errors"] == 0 for v in checked),
            every_steady_ack_at_writer=all(
                routed(a, "b" if phase_of(a.sent_ms, a.sent_ms + a.total_ms, cuts) == "B" else "a")
                for a in desks
                if phase_of(a.sent_ms, a.sent_ms + a.total_ms, cuts) in ("A1", "B", "A2")
            ),
            no_unexpected_status=not unexpected and not invalid_probes,
            correct_app_budget=healthy_budget
            and bool(complete_budgets)
            and max(complete_budgets) <= 4
            and all(s.get("role_limit", 4) == 4 for o in samples for s in o["sites"].values()),
            ready_workers=all(
                p["worker_probes"].get("ok", 0) > 0 and not p["worker_probes"].get("unready") for p in steady
            ),
            both_new_writer_routes=all(
                all(ms is not None for ms in c["first_confirmed_from_new_primary_ms"].values()) for c in cuts
            ),
            equal_desk_effects=ledger["same_desk_rows"]
            and results["a"] == results["b"]
            and not results["a"]["accepted_lost_ids"]
            and not results["a"]["invalid_ids"],
            equal_sender_effects=ledger["same_sender_rows"]
            and sends["a"] == sends["b"]
            and not sends["a"]["errors"]
            and sends["a"]["confirmed_accepted_copies"] > 0
            and sends["a"]["stored_duplicate_copies"] > 0,
            other_tenant=all(d == [("east", "open", 1)] for d in ledger["decoy"].values()),
            all_long_tails_sampled=short or all(v["ok"] >= 20 for v in checked),
        )
        report = dict(
            verdict="PASS" if all(checks.values()) else "FAIL",
            gates=checks,
            application=APP,
            driver=subprocess.check_output(["git", "-C", ROOT, "rev-parse", "HEAD"], text=True).strip(),
            started_utc=start_utc,
            finished_utc=utc(),
            configured_seconds=duration,
            active_seconds=active_seconds,
            versions=versions,
            postgres=postgres,
            key_lifetime_seconds=key_duration,
            native_pool=dict(
                workers_per_site=2,
                slots_per_worker=1,
                role_limit=4,
                reserved_sender_per_site=1,
                max_sampled_connections_across_members=max(complete_budgets, default=None),
            ),
            requested_rtt_ms=args.rtt_ms,
            calibrated_ms=calibration,
            initial_http_paths_ms=boot_paths,
            initial_voters=voters,
            final_voters=final_voters,
            timeline_chain=timeline_chain,
            periodic_seconds=dict(desk=desk_period, sender=sender_period, health=sample_period),
            schedules=pace,
            epochs=epochs,
            switches=cuts,
            ledger=ledger,
            unexpected_http_count=len(unexpected),
        )
        # Persist the workload before ExitStack closes the lab. Keep a failed
        # supervisor exit distinct from an independently reconcilable workload.
        args.summary.write_text(
            json.dumps(dict(report, cleanup_status="PENDING"), indent=2) + "\n"
        )
        journal.record("finished", verdict=report["verdict"], active_seconds=active_seconds, gates=checks)
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_lab_options(parser)
    parser.add_argument("--seconds", type=int, choices=(150, 10800), required=True)
    parser.add_argument("--journal", type=Path, required=True)
    parser.add_argument("--summary", type=Path, required=True)
    args = parser.parse_args()
    prepare_lab(parser, args, need_pgbouncer=False)
    if args.summary.exists() or args.rtt_ms != 50:
        parser.error("Use a fresh summary and the calibrated 50 ms topology")
    journal = Journal(args.journal)
    try:
        journal.record("initializing", configured_seconds=args.seconds, application=APP)
        with TemporaryDirectory(prefix="fp-long-ha-") as work:
            result = run(Path(work), args, journal)
    except BaseException as exc:
        journal.record("incomplete", error_type=type(exc).__name__)
        if args.summary.exists():
            result = json.loads(args.summary.read_text())
            result.update(
                workload_verdict=result["verdict"],
                verdict="INCOMPLETE",
                cleanup_status="FAILED",
                error_type=type(exc).__name__,
            )
        else:
            result = dict(
                verdict="INCOMPLETE",
                error_type=type(exc).__name__,
                configured_seconds=args.seconds,
                application=APP,
            )
        result["cleanup_status"] = "PASS"
    args.summary.write_text(json.dumps(result, indent=2) + "\n")
        raise
    finally:
        journal.close()
    result["cleanup_status"] = "PASS"
    args.summary.write_text(json.dumps(result, indent=2) + "\n")
    return 0 if result["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
