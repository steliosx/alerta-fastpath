"""Measure a bounded generic receiver burst while desks ACK alerts across the HA topology."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from http.client import HTTPException
import json
from pathlib import Path
from queue import Empty, Full, Queue
import shutil
import sys
import subprocess
import tempfile
from threading import Barrier, Event
import time
from uuid import NAMESPACE_URL, uuid5

import psycopg2

from ha_capacity import (ack, add_lab_options, check_tenant, elapsed, latency, observer, observer_summary,
                         prepare_lab, reconcile, routed, wait_pair, wait_replay)
from ha_topology import ROOT, SITES, Topology, http, until
from pool_matrix import row_id

EVENT = "FastpathSenderBurst"
PROFILE = {"sender": {"fields": {"resource": "object", "event": "alarm", "severity": "level",
                                 "value": "receipt", "text": "sent"}, "severities": {"error": "major"},
                      "service": "BurstBench"}}
PATH = "/webhooks/generic/sender"


@dataclass(frozen=True)
class Receipt:
    provider_id: str
    tenant: str
    resource: str
    source_sent_utc: str
    site: str

    def payload(self):
        return {"object": self.resource, "alarm": EVENT, "level": "error",
                "receipt": self.provider_id, "sent": self.source_sent_utc}


@dataclass
class Delivery:
    receipt: Receipt
    copy: int
    offered_ms: float
    state: str = "waiting"
    queued_ms: float | None = None
    left_queue_ms: float | None = None
    depth_after_enqueue: int | None = None
    dispatch_ms: float | None = None
    finished_ms: float | None = None
    http_status: int | None = None
    alert_id: str | None = None
    server_receipt: str | None = None
    app: str | None = None
    error: str | None = None


class SenderQueue(Queue):
    """Record the actual FIFO transitions while Queue holds its mutex."""

    def __init__(self, depth, zero):
        super().__init__(maxsize=depth)
        self.zero = zero

    def _put(self, entry):
        super()._put(entry)
        entry.queued_ms = elapsed(self.zero)
        entry.depth_after_enqueue = self._qsize()

    def _get(self):
        entry = super()._get()
        entry.left_queue_ms = elapsed(self.zero)
        return entry


def make_receipt(i, when):
    tenant = "west" if i % 2 == 0 else "east"
    return Receipt(str(uuid5(NAMESPACE_URL, f"urn:fastpath:sender-burst:{tenant}:{i}")), tenant,
                   f"burst-node-{i // 2}", when.isoformat(timespec="microseconds"), SITES[(i // 2 + i) % 2])


def worker_matches(app, reserve, role, sites=("a",)):
    slots = (("app1",) if role == "desk" else ("app2",)) if reserve else ("app1", "app2")
    return app in {site + "-" + slot for site in sites for slot in slots}


def run_send(lab, entry, zero, allowed_sites=("a",)):
    receipt = entry.receipt
    entry.dispatch_ms = elapsed(zero)
    try:
        code, body, entry.app = http(lab.ports[receipt.site, "desk"], "POST", PATH, receipt.payload(),
                                     "Key " + lab.sender_keys[receipt.tenant], lab.args.desk_timeout)
        entry.http_status = code
        response = body or {}
        alert = response.get("alert", {})
        if (code == 201 and response.get("status") == "ok" and alert.get("id") and alert.get("id") == response.get("id")
                and alert.get("lastReceiveId") and alert.get("customer") == receipt.tenant
                and alert.get("resource") == receipt.resource and alert.get("value") == receipt.provider_id
                and alert.get("text") == receipt.source_sent_utc and worker_matches(entry.app, lab.reserve_workers, "sender", allowed_sites)):
            entry.state, entry.alert_id, entry.server_receipt = "accepted", alert["id"], alert["lastReceiveId"]
        else:
            entry.state = "unexpected_response"
    except (OSError, HTTPException) as exc:
        entry.state, entry.error = "uncertain", type(exc).__name__
    finally:
        entry.finished_ms = elapsed(zero)


def queue_metrics(deliveries):
    # A job's maximum age in the FIFO occurs when it leaves the queue. Applying
    # the same rule at HTTP completion includes in-flight work and keeps the two ages distinct.
    admitted = [e for e in deliveries if e.state != "queue_full"]
    sent = [e for e in admitted if e.dispatch_ms is not None]
    tail_ms = max((e.finished_ms for e in admitted), default=None)
    duration = (max((e.finished_ms or e.offered_ms for e in deliveries), default=0) -
                min((e.offered_ms for e in deliveries), default=0)) / 1000
    count = Counter(e.state for e in deliveries)
    return dict(offered=len(deliveries), client_admitted=len(admitted), http_dispatched=len(sent),
                http_accepted=count["accepted"], states=dict(count), pending_at_end=sum(e.left_queue_ms is None for e in admitted),
                max_waiting_jobs=max((e.depth_after_enqueue for e in admitted), default=0), drain_finished_ms=tail_ms, measured_seconds=round(duration, 6),
                accepted_per_second=round(count["accepted"]/duration, 3) if duration else None,
                peak_oldest_waiting_ms=round(max((e.left_queue_ms - e.queued_ms for e in admitted), default=0), 3),
                peak_oldest_unfinished_ms=round(max((e.finished_ms-e.offered_ms for e in admitted), default=0), 3))


def receipt_ledger(deliveries, rows):
    groups = defaultdict(list)
    for item in deliveries:
        groups[item.receipt.provider_id].append(item)
    persisted = {row[3]: row for row in rows}
    issues = []
    if len(persisted) != len(rows):
        issues.append("provider receipt stored on multiple alert rows")
    unknown = set(persisted) - set(groups)
    issues += [f"{ident} unsolicited stored receipt" for ident in sorted(unknown)]
    server_ids = [d.server_receipt for d in deliveries if d.state == "accepted"]
    if len(server_ids) != len(set(server_ids)):
        issues.append("server returned a repeated receive ID")
    confirmed_copies = ambiguous_applied = 0
    for ident, copies in groups.items():
        source = copies[0].receipt
        accepted = [d for d in copies if d.state == "accepted"]
        uncertain = [d for d in copies if d.state in ("uncertain", "unexpected_response")]
        row = persisted.get(ident)
        if row is None:
            if accepted:
                issues.append(f"{ident} accepted receipt absent")
            continue
        alert_id, tenant, resource, _, text, duplicates, last_receive, history_count = row
        actual = duplicates + 1
        if (tenant != source.tenant or resource != source.resource or text != source.source_sent_utc
                or history_count < 1 or not len(accepted) <= actual <= len(accepted) + len(uncertain)
                or any(item.alert_id != alert_id for item in accepted)
                or (not uncertain and last_receive not in {item.server_receipt for item in accepted})):
            issues.append(f"{ident} receipt membership, duplicate count, tenant or history mismatch")
            continue
        confirmed_copies += len(accepted)
        ambiguous_applied += actual - len(accepted)
    return dict(confirmed_accepted_copies=confirmed_copies, uncertain_applied_copies=ambiguous_applied,
                distinct_stored_receipts=len(rows), stored_duplicate_copies=sum(row[5] for row in rows),
                errors=issues)


def workload(lab, key, args, desk_rows):
    offered = []
    burst_offsets = []
    producer_done = Event()
    drained = Event()
    gate = Barrier(args.senders + 3)
    zero = time.monotonic()
    queue = SenderQueue(args.queue_depth, zero)
    source_clock = datetime.now(timezone.utc)
    def consume():
        gate.wait()
        while not (producer_done.is_set() and queue.empty()):
            try:
                item = queue.get(timeout=.05)
            except Empty:
                continue
            if time.monotonic() - zero >= args.deadline:
                item.state, item.finished_ms = "expired", elapsed(zero)
            else:
                run_send(lab, item, zero)
            queue.task_done()

    def desk(site, offset):
        gate.wait()
        samples = []
        while len(samples) < desk_rows and not drained.is_set() and time.monotonic() - zero < args.deadline:
            samples.append(ack(lab, site, key, row_id(offset + len(samples)), zero))
            drained.wait(args.desk_pause_ms / 1000)
        return samples

    with ThreadPoolExecutor(args.senders + 2) as workers:
        senders = [workers.submit(consume) for _ in range(args.senders)]
        desks = [workers.submit(desk, site, 1 + j * desk_rows) for j, site in enumerate(SITES)]
        gate.wait()
        start = time.monotonic()
        try:
            for burst in range(args.bursts):
                target = start + burst * args.interval_ms / 1000
                time.sleep(max(0, target-time.monotonic()))
                burst_offsets.append(elapsed(zero))
                for ix in range(args.events_per_burst):
                    number = burst * args.events_per_burst + ix
                    receipt = make_receipt(number, source_clock + timedelta(seconds=time.monotonic()-zero))
                    for copy in range(2 if number % args.duplicate_every == 0 else 1):
                        item = Delivery(receipt, copy, elapsed(zero))
                        offered.append(item)
                        try:
                            queue.put_nowait(item)
                        except Full:
                            item.state = "queue_full"
        finally:
            producer_done.set()
        try:
            for job in senders:
                job.result()
        finally:
            drained.set()
        samples = [item for job in desks for item in job.result()]
    return offered, samples, burst_offsets


def pool_allocation(lab):
    allocations = {}
    aliases = {"fp_desk", "fp_sender"} if lab.reserve_workers else {"fastpath"}
    for site in SITES:
        with closing(psycopg2.connect(host="127.0.0.1", port=lab.ports[site, "pool"], dbname="pgbouncer",
                                     user="fp_app", password=lab.secret["app"], connect_timeout=3)) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SHOW DATABASES")
                columns = [c.name for c in cur.description]
                data = [dict(zip(columns, row)) for row in cur.fetchall()]
            allocations[site] = {r["name"]: {"database": r["database"], "pool_size": int(r["pool_size"]),
                                 "max_connections": int(r["max_connections"])} for r in data if r["name"] in aliases}
    per_alias = 2 // len(aliases)
    valid = all(set(allocations[s]) == aliases and
                all(r["database"] == "fastpath" and r["pool_size"] == r["max_connections"] == per_alias
                    for r in allocations[s].values()) for s in SITES)
    return allocations, valid


def arm(directory, args, pool, layout):
    started = datetime.now(timezone.utc).isoformat()
    reserve = layout == "reserved"
    lab = Topology(directory, args, reserve_workers=reserve, inbound_profile=PROFILE)
    desk_rows = 1 + int(args.deadline * 1000 / args.desk_pause_ms)
    east_decoy = 2 * desk_rows + 1
    with ExitStack() as services:
        calibration = lab.start_cluster(services)
        key = lab.start_apps(services, pool, east_decoy)
        actual_pools, pool_ok = pool_allocation(lab) if pool == "pgbouncer" else (
            {s: {"app1": 1, "app2": 1} for s in SITES}, True)
        timeline = wait_pair(lab, "a")
        check_tenant(lab, key, row_id(east_decoy), "a")
        # The dedicated sender backend must complete its own two readiness checks.
        # An intentionally invalid body exercises ingress and scope without adding a receipt.
        def warm_receiver(site):
            port = lab.ports[site, "desk"]
            for token, expected in ((key, 403), (lab.sender_keys["west"], 400)):
                code, _, instance = http(port, "POST", PATH, {}, "Key " + token)
                if code == 503 and instance is None:
                    return False
                if code != expected or not worker_matches(instance, reserve, "sender"):
                    raise RuntimeError(f"Receiver scope/routing preflight from {site}: got {code} on {instance}, "
                                       f"expected {expected} on writer-site receiver")
            return True
        for site in SITES:
            until(lambda: warm_receiver(site), f"{site} receiver ingress readiness", 30, lab.procs)
        with ThreadPoolExecutor(1) as thread:
            stop = Event()
            watcher = thread.submit(observer, lab, stop)
            try:
                deliveries, desks, offsets = workload(lab, key, args, desk_rows)
            finally:
                stop.set()
            observed = watcher.result()
        fence = wait_replay(lab, "a")
        records = {s: lab.sql(s, """SELECT id,customer,resource,value,text,duplicate_count,last_receive_id,
                               cardinality(history) FROM alerts WHERE event=%s ORDER BY id""", (EVENT,)) for s in SITES}
        ledger = receipt_ledger(deliveries, records["a"])
        row_hashes = {s: sha256(json.dumps(rows, separators=(",", ":"), ensure_ascii=True).encode()).hexdigest()
                      for s, rows in records.items()}
        desk_ledger = {site: reconcile(lab, site, desks) for site in SITES}
        foreign_denied = {}
        for tenant in ("east", "west"):
            sample = next((r for r in records["a"] if r[1] != tenant), None)
            foreign_denied[tenant] = bool(sample and http(lab.ports["b", "desk"], "GET", "/alert/" + sample[0],
                                                          auth="Key " + lab.sender_keys[tenant])[0] == 404)
        queue_stats = queue_metrics(deliveries)
        start = min(d.offered_ms for d in deliveries)
        stop = max(d.finished_ms or d.offered_ms for d in deliveries)
        overlapping = [d for d in desks if d.sent_ms < stop and d.sent_ms + d.total_ms > start]
        desk_stats = latency(overlapping)
        writer = observer_summary(observed, "a")
        role_cap = lab.sql("a", "SELECT rolconnlimit FROM pg_roles WHERE rolname='fp_app'")[0][0]
        checks = dict(writers=wait_pair(lab, "a") == timeline, quorum=lab.voters() == ["a", "b", "c"],
                      budget=pool_ok and role_cap == 4 and 0 < (writer["max_observed_app_backends"] or 0) <= 4,
                      observed_streaming=writer["streaming_lag_byte_samples"] > 0,
                      sender_rows_match=records["a"] == records["b"] and not ledger["errors"],
                      scoped_access=all(foreign_denied.values()),
                      bounded_queue=queue_stats["pending_at_end"] == 0 and queue_stats["max_waiting_jobs"] <= args.queue_depth,
                      accepted_every_dispatched=queue_stats["http_accepted"] == queue_stats["client_admitted"] > 0,
                      desk_confirmed=all(routed(d, "a") and worker_matches(d.put_app, reserve, "desk")
                                         and worker_matches(d.get_app, reserve, "desk") for d in desks),
                      desk_overlap=all(desk_stats[s]["attempts"] > 0 for s in SITES),
                      desk_persistence=desk_ledger["a"] == desk_ledger["b"] and
                      not desk_ledger["a"]["accepted_lost_ids"] and not desk_ledger["a"]["invalid_ids"])
        return dict(pool=pool, layout=layout, started_utc=started, observed_until_utc=datetime.now(timezone.utc).isoformat(),
                    postgres=lab.sql("a", "SHOW server_version")[0][0], seeded_desk_and_decoy_rows=east_decoy, verdict="PASS" if all(checks.values()) else "FAIL", gates=checks,
                    injected_rtt_ms=args.rtt_ms, calibrated_median_ms=calibration, role_cap=role_cap, database_pools=actual_pools,
                    steady_writer="a", replay_fence_lsn=fence, observer=writer, queue=queue_stats,
                    receiver_persistence=ledger,
                    final_rows={"columns": ["id", "tenant", "resource", "provider_receipt", "provider_sent_utc",
                                            "duplicates", "last_server_receipt", "history_entries"],
                                "rows": records["a"], "sha256_by_site": row_hashes},
                    other_tenant_404=foreign_denied, desks_overlapping_burst=desk_stats,
                    desk_persistence=desk_ledger, offered_burst_ms=offsets, receipts=[asdict(d) for d in deliveries],
                    desk_samples=[asdict(d) for d in desks], wal_samples=observed)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    add_lab_options(p)
    p.add_argument("--pool", choices=("native", "pgbouncer", "both"), default="both")
    p.add_argument("--pool-order", choices=("native-first", "pgbouncer-first"), default="native-first")
    p.add_argument("--layout-order", choices=("shared-first", "reserved-first"), default="shared-first")
    p.add_argument("--bursts", type=int, default=12)
    p.add_argument("--events-per-burst", type=int, default=16, help="Logical provider receipts per burst before replays")
    p.add_argument("--interval-ms", type=int, default=750)
    p.add_argument("--queue-depth", type=int, default=32)
    p.add_argument("--senders", type=int, default=6)
    p.add_argument("--duplicate-every", type=int, default=4)
    p.add_argument("--desk-pause-ms", type=int, default=50)
    p.add_argument("--deadline", type=int, default=120, help="Stop starting new work after this many seconds")
    args = p.parse_args()
    bounds = ((args.bursts, 1, 40), (args.events_per_burst, 2, 64), (args.interval_ms, 100, 5000),
              (args.queue_depth, 2, 128), (args.senders, 1, 16), (args.duplicate_every, 1, 99),
              (args.desk_pause_ms, 25, 500), (args.deadline, 5, 240))
    if any(not lo <= value <= hi for value, lo, hi in bounds) or (args.bursts-1)*args.interval_ms >= 1000*args.deadline:
        p.error("parameters exceed the bounded local workload or the burst schedule exceeds its deadline")
    logs = prepare_lab(p, args, need_pgbouncer=args.pool != "native")
    pools = (("native", "pgbouncer") if args.pool_order == "native-first" else ("pgbouncer", "native"))
    if args.pool != "both":
        pools = (args.pool,)
    layouts = ("shared", "reserved") if args.layout_order == "shared-first" else ("reserved", "shared")
    version = lambda exe, flag: subprocess.check_output([str(exe), flag], text=True,
                                                        stderr=subprocess.STDOUT, timeout=10).splitlines()[0]
    versions = {"etcd": version(args.etcd, "--version"), "haproxy": version(args.haproxy, "-v"),
                "patroni": version(args.patroni, "--version"), "python": sys.version.split()[0],
                "gunicorn": version(Path(sys.executable).parent / "gunicorn", "--version")}
    if "pgbouncer" in pools:
        versions["pgbouncer"] = version(args.pgbouncer, "-V")
    result = dict(schema=2, versions=versions, started_utc=datetime.now(timezone.utc).isoformat(),
                  source=subprocess.check_output(["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True).strip(),
                  profile="healthy asynchronous pair, C witness, fixed four application backend slots",
                  parameters={name: getattr(args, name) for name in ("bursts", "events_per_burst", "interval_ms",
                      "queue_depth", "senders", "duplicate_every", "desk_pause_ms", "deadline", "app_check_ms",
                      "desk_timeout", "app_probe", "layout_order", "pool_order")}, arms=[])
    for pool in pools:
        for layout in layouts:
            with tempfile.TemporaryDirectory(prefix="fp-burst-") as work:
                directory = Path(work)
                try:
                    result["arms"].append(arm(directory, args, pool, layout))
                except Exception as exc:
                    result["incomplete_arm"] = {"pool": pool, "layout": layout, "error_type": type(exc).__name__}
                    print(json.dumps(result, indent=2))
                    raise
                finally:
                    if logs:
                        for f in directory.glob("*.log"):
                            shutil.copyfile(f, logs / (f"{pool}-{layout}-" + f.name))
    print(json.dumps(result, indent=2))
    return 0 if all(a["verdict"] == "PASS" for a in result["arms"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
