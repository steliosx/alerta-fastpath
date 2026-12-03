"""A short remote application-path failure with stable PostgreSQL leadership and exact receipt accounting."""

import argparse
from copy import copy
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict, replace
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
import time
from urllib.parse import urlencode

from app_health_observer import ProbeCounter, delta, settled
from app_path_fault import Fault, faultable
from ha_capacity import (
    ack,
    accounting,
    add_lab_options,
    check_tenant,
    elapsed,
    http_path_samples,
    observer,
    prepare_lab,
    routed,
    stored_desk_effects,
    wait_pair,
    wait_replay,
)
from ha_sender_burst import (
    Delivery,
    EVENT,
    PATH,
    PROFILE,
    make_receipt,
    receipt_ledger,
    run_send,
)
from ha_shift_long import APP, STORE, Journal, export_app, scoped_read, summarize
from ha_topology import ROOT, SITES, Topology, http, until
from pool_matrix import row_id

CUT_SECONDS = 6
PROVIDERS = 48
RECONNECT_CLIENTS = 8
PER_SITE = 300
TARGET = row_id(2 * PER_SITE + 1)
DECOY = row_id(2 * PER_SITE + 2)
PACING = {"simultaneous": 0, "staggered": 0.05}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class EdgeLab(Topology):
    def __init__(self, root, args):
        super().__init__(
            root,
            args,
            reserve_workers=True,
            inbound_profile=PROFILE,
            application_root=export_app(root),
        )
        self.links = {slot: Fault() for slot in ("app1", "app2")}
        self.probes = ProbeCounter(root) if args.probe_intervals else None

    def run(self, stack, name, argv, env=None):
        if self.probes:
            argv = self.probes.configure(name, argv)
        return super().run(stack, name, argv, env)

    def remote_path(self, stack, site, kind):
        port = super().remote_path(stack, site, kind)
        # Only the B HAProxy uses these remote app links to the A site's workers.
        if site == "a" and kind in self.links:
            return stack.enter_context(faultable(port, self.links[kind]))
        return port


def receipt(n, site):
    return replace(make_receipt(n, datetime.now(timezone.utc)), site=site)


def send(lab, rec, copy, zero):
    item = Delivery(rec, copy, elapsed(zero))
    run_send(lab, item, zero)
    return item


def discover(lab, rec):
    """Reconcile a pending effect over a healthy, authenticated canonical application route."""
    qs = urlencode({"resource": rec.resource, "event": EVENT, "page-size": 10})
    code, body, app = http(
        lab.ports["a", "desk"],
        "GET",
        "/alerts?" + qs,
        auth="Key " + lab.sender_keys[rec.tenant],
    )
    require(
        code == 200 and app == "a-app1" and body.get("status") == "ok",
        "Canonical discovery unavailable",
    )
    rows = body.get("alerts", [])
    require(
        body.get("total") == len(rows) and len(rows) <= 1,
        "Ambiguous or truncated provider identity",
    )
    if rows:
        row = rows[0]
        expected = (
            rec.resource,
            rec.tenant,
            rec.provider_id,
            rec.source_sent_utc,
            0,
            EVENT,
        )
        require(
            tuple(
                row.get(k)
                for k in (
                    "resource",
                    "customer",
                    "value",
                    "text",
                    "duplicateCount",
                    "event",
                )
            )
            == expected,
            "Canonical provider lookup returned the wrong immutable marker",
        )
        return row["id"]
    return None


def receiver_ready(lab, site):
    code, _, app = http(
        lab.ports[site, "desk"], "POST", PATH, {}, "Key " + lab.sender_keys["west"], 2
    )
    return code in (400, 422) and app == "a-app2"


def desks(lab, site, key, zero, stop):
    records = []
    reads = []
    for i in range(PER_SITE):
        if stop.is_set():
            break
        tenant = "west" if site == "a" else "east"
        reads.append(
            scoped_read(lab, site, tenant, lab.sender_keys[tenant], "queue", zero)
        )
        records.append(
            ack(lab, site, key, row_id(1 + i + (site == "b") * PER_SITE), zero)
        )
        stop.wait(0.10)
    return records, reads


def phase(start, end, cut, restore, ready, drained, desks_ready):
    borders = (cut, restore, ready, drained, desks_ready)
    if any(start < t <= end for t in borders):
        return "boundary"
    return (
        "before",
        "cut",
        "path_recovery",
        "sender_reconnect",
        "desk_recovery",
        "after",
    )[sum(start >= t for t in borders)]


def desk_summary(acks, reads, marks):
    ret = {}
    for site in SITES:
        rows = [
            dict(
                site=a.desk,
                op="ack_plus_readback",
                ms=a.total_ms,
                start=a.sent_ms,
                end=a.sent_ms + a.total_ms,
                status=a.put_status,
                ok=routed(a, "a"),
            )
            for a in acks
            if a.id != TARGET
        ]
        rows.extend(
            dict(
                site=r["site"],
                op="queue",
                ms=r["ms"],
                start=r["start_ms"],
                end=r["end_ms"],
                status=r["status"],
                ok=r["ok"] and r["app"] == "a-app1",
            )
            for r in reads
        )
        by_phase = {}
        for label in (
            "before",
            "cut",
            "path_recovery",
            "sender_reconnect",
            "desk_recovery",
            "after",
            "boundary",
        ):
            by_phase[label] = {
                op: summarize(
                    [
                        r
                        for r in rows
                        if r["site"] == site
                        and r["op"] == op
                        and phase(r["start"], r["end"], *marks) == label
                    ]
                )
                for op in ("queue", "ack_plus_readback")
            }
        ret[site] = by_phase
    return ret


def recovered(acks, restore):
    result = {}
    for site in SITES:

        def done(a):
            return a.sent_ms + a.total_ms

        eligible = [
            a for a in acks if a.desk == site and a.id != TARGET and routed(a, "a")
        ]
        post = [a for a in eligible if a.sent_ms >= restore]
        require(post, "No confirmed post-restoration action on " + site)
        earliest = min(done(a) for a in post)
        before = [done(a) for a in eligible if done(a) < earliest]
        result[site] = dict(
            restore_to_first_new_action_complete_ms=round(earliest - restore, 3),
            gap_between_successful_samples_ms=round(earliest - max(before), 3)
            if before
            else None,
        )
    return result


def arm(directory, args, mode, journal):
    directory.mkdir()
    lab = EdgeLab(directory, args)
    zero = time.monotonic()

    def record(kind, **fields):
        journal.record(kind, arm=directory.name, at_ms=elapsed(zero), **fields)

    measure = {}

    def snapshot(label):
        if lab.probes:
            measure[label] = lab.probes.snapshot(lab, zero)

    def sleep_until(when):
        time.sleep(max(0, zero + when / 1000 - time.monotonic()))

    with ExitStack() as services:
        calibration = lab.start_cluster(services)
        key = lab.start_apps(services, "native", 2 * PER_SITE + 2)
        timeline = wait_pair(lab, "a")
        voters = lab.voters()
        check_tenant(lab, key, DECOY, "a")
        for site in SITES:
            until(
                lambda: receiver_ready(lab, site),
                site + " authenticated reserved sender",
                30,
                lab.procs,
            )
        paths = http_path_samples(lab, "a")
        if lab.probes:
            until(
                lambda: settled(lab.probes.states()),
                "all eight checked application paths",
                30,
                lab.procs,
            )
            lab.probes.prepare(lab)
            snapshot("idle_start")
            time.sleep(18)
            snapshot("idle_end")
            if not all(
                measure["idle_end"]["workers"][w].get("200", 0)
                > measure["idle_start"]["workers"][w].get("200", 0)
                for w in measure["idle_end"]["workers"]
            ):
                raise RuntimeError(
                    "Expected completed 200 GTG responses from all four worker hooks"
                )
        record("workload", mode=mode, timeline=timeline, voters=voters, paths_ms=paths)
        stop = Event()
        with ThreadPoolExecutor(6) as service_clients:
            trace = (
                service_clients.submit(lab.probes.trace, zero, stop)
                if lab.probes
                else None
            )
            obs = service_clients.submit(observer, lab, stop)
            desk_jobs = {
                s: service_clients.submit(desks, lab, s, key, zero, stop) for s in SITES
            }
            deliveries = []
            held_sender = receipt(10000, "b")
            try:
                time.sleep(7)
                snapshot("before_fault")
                lab.links["app1"].arm(("PUT /alert/" + TARGET + "/action").encode())
                lab.links["app2"].arm(("POST " + PATH).encode())
                pending_ack = service_clients.submit(ack, lab, "b", key, TARGET, zero)
                pending_sender = service_clients.submit(send, lab, held_sender, 0, zero)
                for slot in ("app1", "app2"):
                    require(
                        lab.links[slot].held.wait(5),
                        "Did not capture the controlled upstream response " + slot,
                    )
                require(
                    (
                        lab.links["app1"].upstream_status,
                        lab.links["app2"].upstream_status,
                    )
                    == (200, 201),
                    "Held response did not contain the application's successful status",
                )
                require(
                    lab.sql(
                        "a",
                        "SELECT customer,status,cardinality(history) FROM alerts WHERE id=%s",
                        (TARGET,),
                    )
                    == [("west", "ack", 2)],
                    "ACK was not durably visible on the primary before cut",
                )
                before_sender = discover(lab, held_sender)
                require(
                    before_sender, "Submitted provider receipt was absent before cut"
                )
                held_status = {k: v.upstream_status for k, v in lab.links.items()}
                record(
                    "responses_withheld",
                    upstream_status=held_status,
                    writer_saw_ack=True,
                    writer_saw_provider=bool(before_sender),
                )
                cut = elapsed(zero)
                for link in lab.links.values():
                    link.disconnect()
                record("link_cut", cut_ms=cut)
                held_ack = pending_ack.result(timeout=8)
                initial_delivery = pending_sender.result(timeout=8)
                deliveries.append(initial_delivery)
                require(
                    not held_ack.accepted and initial_delivery.state != "accepted",
                    "Client unexpectedly received a withheld success",
                )

                offered = [receipt(11000 + i, "b") for i in range(PROVIDERS)]
                with ThreadPoolExecutor(RECONNECT_CLIENTS) as storm:
                    failed = list(storm.map(lambda r: send(lab, r, 0, zero), offered))
                deliveries.extend(failed)
                require(
                    all(x.state != "accepted" for x in failed),
                    "Remote receive succeeded through isolated app links",
                )
                # Sender effects are still possible after a missing response. In this controlled run all
                # interrupted handlers have returned; the canonical writer is reachable independently.
                presence = {
                    r.provider_id: discover(lab, r) for r in [held_sender] + offered
                }
                require(
                    presence[held_sender.provider_id] == before_sender
                    and not any(presence[r.provider_id] for r in offered),
                    "Canonical pending/committed classification differed",
                )
                local_controls = [
                    send(lab, receipt(13000 + i, "a"), 0, zero) for i in range(2)
                ]
                deliveries.extend(local_controls)
                require(
                    all(x.state == "accepted" for x in local_controls),
                    "Healthy local sender was interrupted",
                )
                cut_voters = lab.voters()
                cut_role = wait_pair(lab, "a")
                sleep_until(cut + CUT_SECONDS * 1000)
                restore = elapsed(zero)
                for link in lab.links.values():
                    link.restore()
                record(
                    "link_restored",
                    restore_ms=restore,
                    nonempty_effects=sum(bool(x) for x in presence.values()),
                    pending=len(offered),
                    cut_voters=cut_voters,
                    timeline=cut_role,
                )
                until(
                    lambda: receiver_ready(lab, "b"),
                    "remote reserved sender recovery",
                    15,
                    lab.procs,
                )
                ready = elapsed(zero)

                def replay(index_and_receipt):
                    i, r = index_and_receipt
                    sleep_until(ready + 1000 * PACING[mode] * i)
                    return send(lab, r, 1, zero)

                with ThreadPoolExecutor(RECONNECT_CLIENTS) as storm:
                    resumed = list(storm.map(replay, enumerate(offered)))
                deliveries.extend(resumed)
                drained = elapsed(zero)
                require(
                    all(x.state == "accepted" for x in resumed),
                    "Recovered provider backlog did not drain",
                )
                record(
                    "reconnected",
                    ready_ms=ready,
                    drained_ms=drained,
                    submitted=len(resumed),
                )

                # HAProxy checks the reserved desk and sender independently. A drained sender
                # does not prove the desk path has returned. Keep collecting desk errors while
                # waiting for a tenant-validated queue response on the remote desk worker.
                def desk_ready():
                    probe = scoped_read(
                        lab, "b", "east", lab.sender_keys["east"], "queue", zero
                    )
                    return probe["ok"] and probe["app"] == "a-app1"

                until(desk_ready, "remote reserved desk recovery", 15, lab.procs)
                desks_ready = elapsed(zero)
                record(
                    "remote_desk_available_after_sender_drain",
                    at_desks_ready_ms=desks_ready,
                )
                snapshot("steady_start")
                time.sleep(7)
                snapshot("steady_end")
            finally:
                stop.set()
                for link in lab.links.values():
                    link.restore()
            desk_attempts = [held_ack]
            reads = []
            for job in desk_jobs.values():
                a, q = job.result()
                desk_attempts.extend(a)
                reads.extend(q)
            observations = obs.result()
        fence = wait_replay(lab, "a")
        role_after = wait_pair(lab, "a")
        voters_after = lab.voters()
        check_tenant(lab, key, DECOY, "a")
        desk_rows = {s: stored_desk_effects(lab, s, desk_attempts) for s in SITES}
        sender_rows = {s: lab.sql(s, STORE, (EVENT,)) for s in SITES}
        desk_ledger = {
            s: accounting(desk_attempts, rows) for s, rows in desk_rows.items()
        }
        send_ledger = {
            s: receipt_ledger(deliveries, rows) for s, rows in sender_rows.items()
        }
        decoys = {
            s: lab.sql(
                s,
                "SELECT customer,status,cardinality(history) FROM alerts WHERE id=%s",
                (DECOY,),
            )
            for s in SITES
        }
        phases = desk_summary(
            desk_attempts, reads, (cut, restore, ready, drained, desks_ready)
        )
        timings = recovered(desk_attempts, restore)
        role_samples = [o for o in observations if "in_recovery" in o]
        total_connections = [
            a["app_backends"] + b["app_backends"]
            for a, b in zip(observations[::2], observations[1::2])
            if "app_backends" in a and "app_backends" in b
        ]
        steady = all(
            phases[s][label][op]["ok"] >= 10 and phases[s][label][op]["errors"] == 0
            for s in SITES
            for op in ("queue", "ack_plus_readback")
            for label in ("before", "after")
        )
        stable_primary = (
            len(role_samples) == len(observations)
            and len(role_samples) > 20
            and all(o["in_recovery"] == (o["site"] == "b") for o in role_samples)
        )
        wal = [w for o in observations if o["site"] == "a" for w in o.get("wal", [])]
        interrupts = phases["b"]["cut"]
        desk_account = desk_ledger["a"]
        sends = send_ledger["a"]
        verdicts = dict(
            cut_duration=6000 <= restore - cut < 10000,
            no_promotion=timeline == cut_role == role_after and stable_primary,
            quorum=voters == cut_voters == voters_after == ["a", "b", "c"],
            async_replication=bool(wal)
            and all(w["state"] == "streaming" and w["sync"] == "async" for w in wal),
            sampled_budget=bool(total_connections) and 0 < max(total_connections) <= 4,
            scoped_desks=steady
            and all(r["app"] == "a-app1" for r in reads if r["ok"])
            and all(
                a.put_app == a.get_app == "a-app1" for a in desk_attempts if a.confirmed
            ),
            local_desk_continued=all(
                phases["a"]["cut"][k]["ok"] > 0 and phases["a"]["cut"][k]["errors"] == 0
                for k in interrupts
            ),
            remote_desk_cut=all(
                v["errors"] > 0 and not v["ok"] for v in interrupts.values()
            ),
            equal_desk_rows=desk_rows["a"] == desk_rows["b"]
            and not desk_account["accepted_lost_ids"]
            and not desk_account["invalid_ids"]
            and TARGET in desk_account["uncertain_applied_ids"],
            equal_sender_rows=sender_rows["a"] == sender_rows["b"]
            and not sends["errors"]
            and sends["confirmed_accepted_copies"] == PROVIDERS + 2
            and sends["uncertain_applied_copies"] == 1
            and sends["stored_duplicate_copies"] == 0
            and sends["distinct_stored_receipts"] == PROVIDERS + 3,
            foreign_control=all(
                rows == [("east", "open", 1)] for rows in decoys.values()
            ),
            both_desks_recovered=all(
                timings[s]["restore_to_first_new_action_complete_ms"] < 10000
                for s in SITES
            ),
        )
        result = dict(
            verdict="PASS" if all(verdicts.values()) else "FAIL",
            gates=verdicts,
            layout=mode,
            timeline=[timeline, cut_role, role_after],
            voters=[voters, cut_voters, voters_after],
            rtt_ms=calibration,
            http_paths_ms=paths,
            cut_ms=cut,
            restore_ms=restore,
            ready_ms=ready,
            drain_ms=drained,
            remote_desk_validated_after_drain_ms=desks_ready,
            restore_to_sender_ready_ms=round(ready - restore, 3),
            ready_to_queue_drain_ms=round(drained - ready, 3),
            dispatch_span_ms=round(
                max(x.dispatch_ms for x in resumed)
                - min(x.dispatch_ms for x in resumed),
                3,
            ),
            first_post_restore_desk=timings,
            desk_phases=phases,
            held_upstream_status=held_status,
            held_desk_target=TARGET,
            canonical_effects_before_reconnect=presence,
            held_desk_client_status=held_ack.put_status,
            held_sender_client_status=initial_delivery.http_status,
            withheld_sender_provider_id=held_sender.provider_id,
            ignored_committed_from_replay=[held_sender.provider_id],
            pending_before_drain=PROVIDERS,
            first_send_failures=dict(Counter(str(x.http_status) for x in failed)),
            timeline_wal_fence=fence,
            max_sampled_connections=max(total_connections, default=None),
            desk_accounting=desk_ledger,
            sender_accounting=send_ledger,
            decoys=decoys,
            raw_desk_attempts=[asdict(a) for a in desk_attempts],
            raw_scoped_queue_reads=reads,
            raw_deliveries=[asdict(x) for x in deliveries],
            member_desk_rows=desk_rows,
            member_sender_rows=sender_rows,
            role_samples=observations,
        )
        if lab.probes:
            windows = {
                label: delta(measure[left], measure[right])
                for label, left, right in (
                    ("idle", "idle_start", "idle_end"),
                    ("before", "idle_end", "before_fault"),
                    ("fault_through_drain", "before_fault", "steady_start"),
                    ("after", "steady_start", "steady_end"),
                )
            }
            idle = windows["idle"]
            result["app_health"] = dict(
                interval_ms=args.app_check_ms,
                role_interval_ms=500,
                rise=2,
                fall=2,
                query_id=str(lab.probes.query_id),
                query="SELECT true",
                windows=windows,
                snapshots=measure,
                state_transitions=trace.result(),
                sample_interval_ms=150,
            )
            qualified = (
                all(idle["workers_200"].values())
                and idle["gtg_sql"] > 0
                and idle["http_failures"] == 0
                and abs(idle["gtg_sql"] - sum(idle["workers_200"].values())) <= 8
            )
            result["gates"]["identified_healthy_database_probe"] = qualified
            if not qualified:
                result["verdict"] = "FAIL"
        record("complete", verdict=result["verdict"], gates=verdicts)
        return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    add_lab_options(p)
    p.add_argument("--repetitions", type=int, choices=(1, 2), default=2)
    p.add_argument(
        "--probe-intervals",
        action="store_true",
        help="Compare only 500/1000/2000ms application checks with immediate replay",
    )
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--journal", type=Path, required=True)
    args = p.parse_args()
    if args.output.exists() or args.journal.exists() or args.rtt_ms != 50:
        p.error("Use new evidence paths and the fixed 50ms topology")
    prepare_lab(p, args, need_pgbouncer=False)
    journal = Journal(args.journal)
    report = dict(
        verdict="INCOMPLETE",
        driver=subprocess.check_output(
            ["git", "-C", ROOT, "rev-parse", "HEAD"], text=True
        ).strip(),
        application=APP,
        profiles=[],
        per_site_workers=2,
        native_slots_per_worker=1,
        providers_per_recovery=PROVIDERS,
        offered_clients=RECONNECT_CLIENTS,
    )
    try:
        with TemporaryDirectory(prefix="fp-edge-") as tmp:
            for rep in range(args.repetitions):
                sequence = (
                    [(ms, "simultaneous") for ms in (500, 1000, 2000)]
                    if args.probe_intervals
                    else [(args.app_check_ms, name) for name in PACING]
                )
                for ms, name in sequence if rep % 2 == 0 else reversed(sequence):
                    case = copy(args)
                    case.app_check_ms = ms
                    profile = arm(
                        Path(tmp) / f"{rep + 1}-{ms}-{name}", case, name, journal
                    )
                    profile["repetition"] = rep + 1
                    report["profiles"].append(profile)
                    args.output.write_text(
                        json.dumps(report, separators=(",", ":")) + "\n"
                    )
        report["verdict"] = (
            "PASS"
            if all(p["verdict"] == "PASS" for p in report["profiles"])
            else "FAIL"
        )
    except Exception as exc:
        journal.record("stopped", error_type=type(exc).__name__)
        raise
    finally:
        args.output.write_text(json.dumps(report, separators=(",", ":")) + "\n")
        journal.close()
    return 0 if report["verdict"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
