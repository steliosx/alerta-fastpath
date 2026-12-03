"""Reconcile permanent links and receiver receipts after a fenced, asynchronous primary loss."""

import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
from tempfile import TemporaryDirectory
import time

from ha_capacity import add_lab_options, elapsed, prepare_lab, wait_pair, wait_replay
from ha_page_placement import digest, expected
from ha_sender_burst import PATH, PROFILE
from ha_site_loss import (
    LossTopology, closed_port, dcs_witness, fence, gap_bytes, private_postmaster,
    promoted_timeline, wal,
)
from ha_topology import ROOT, SITES, Topology, VOTERS, http, until
from installed_pilot_promotion import (
    PAGE, SOURCE, TENANTS, WHEEL, Pilot, assert_installed, get, index_ddl,
)


class InstalledLoss(Pilot, LossTopology):
    """Combine the installed-worker verifier with the previously reviewed private fencing handles."""

    def __init__(self, path, args, folder):
        Topology.__init__(self, path, args, application_root=folder, inbound_profile=PROFILE)
        self.handles = {}
        self.wal_stacks = {}


def payload(tenant, kind, event):
    return dict(object=f"receipt-lab-{kind}-{tenant}", alarm="FencedReceipt", level="error", receipt=event, sent=event)


def send(lab, site, writer, tenant, body):
    status, data, worker = http(lab.ports[site, "desk"], "POST", PATH, body, "Key " + lab.sender_keys[tenant], 10)
    assert status == 201 and worker.startswith(writer + "-"), ("confirmed receive", status, worker)
    alert = data["alert"]
    assert alert["id"] == data["id"] and alert["customer"] == tenant
    assert alert["text"] == alert["value"] == body["sent"] and alert["resource"] == body["object"]
    return dict(parent=alert["id"], receipt=alert["lastReceiveId"], duplicates=alert["duplicateCount"],
                text=alert["text"], resource=alert["resource"], customer=tenant)


def physical(lab, site):
    rows = lab.sql(site, """SELECT customer,resource,id,last_receive_id,duplicate_count,text,value,
                         row_to_json(a)::text FROM alerts a WHERE resource LIKE 'receipt-lab-%'
                         ORDER BY customer,resource""")
    state = {}
    for tenant, resource, parent, receipt, duplicates, text, value, raw in rows:
        assert tenant in TENANTS and text == value and resource not in state
        state[resource] = dict(parent=parent, receipt=receipt, duplicates=duplicates, text=text,
                               resource=resource, customer=tenant, row_sha256=sha256(raw.encode()).hexdigest())
    return state


def verify_rows(physical_state, accepted):
    assert len(physical_state) == len(accepted)
    for item in accepted:
        actual = physical_state[item["resource"]]
        assert all(actual[k] == v for k, v in item.items()), ("database receipt differs", item)


def lookup_cases(ledger):
    # Probe every old and new identifier as both owner and foreign tenant, including a permanent
    # identifier which existed ONLY on the lost primary. Deduplicate the initial id==receipt.
    ids = {}
    for phase, rows in ledger.items():
        for item in rows:
            for key in ("parent", "receipt"):
                ids.setdefault(item[key], []).append(phase + "/" + item["customer"] + "/" + key)
    return ids


def contracts(lab, writer, physical_truth, ledger):
    found = {}
    for target in physical_truth.values():
        for ident in (target["parent"], target["receipt"]):
            found[target["customer"], ident] = target
    samples = []
    ids = lookup_cases(ledger)
    for tenant in TENANTS:
        page = expected(lab, writer, tenant)
        expected_routes = [(s, "desk") for s in SITES] + [(writer, "app1"), (writer, "app2")]
        for ident, labels in [(None, ["first-page"]), *ids.items()]:
            digests = set()
            for site, route in expected_routes:
                status, body, worker, statements = get(lab, lab.ports[site, route], PAGE if ident is None else "/alert/" + ident, tenant)
                assert worker.startswith(writer + "-") and (route == "desk" or worker == site + "-" + route)
                enabled = worker.endswith("app1")
                if ident is None:
                    assert status == 200 and body["total"] == page["total"] and body["statusCounts"] == page["status"]
                    assert body["severityCounts"] == page["severity"] and all(a["customer"] == tenant for a in body["alerts"])
                    assert [(a["id"], a["text"]) for a in body["alerts"]] == list(zip(page["ids"], page["texts"]))
                    want = "one_page" if enabled else "counts,list"
                else:
                    target = found.get((tenant, ident))
                    if target:
                        item = body.get("alert", {})
                        assert status == 200 and (item["id"], item["lastReceiveId"], item["customer"], item["text"],
                            item["value"], item["duplicateCount"], item["resource"]) == (
                            target["parent"], target["receipt"], tenant, target["text"], target["text"],
                            target["duplicates"], target["resource"])
                    else:
                        assert status == 404 and "alert" not in body and body["requestId"] == "196b5459-8512-4022-8001-2a1485324af4"
                    want = "" if target and target["parent"] == ident else ("sparse" if enabled else "ordinary")
                assert statements == want, (tenant, labels, status, worker, statements, want)
                hashed = digest(body)
                samples.append(dict(tenant=tenant, lookup=ident or "page", site=site, route=route, worker=worker,
                                    status=status, sql=statements, digest=hashed))
                digests.add(hashed)
            assert len(digests) == 1, ("flag or route response divergence", tenant, labels)
    return dict(source_labels=ids, samples=samples)


def run(folder, args):
    site, files = assert_installed(args.wheel)
    lab = InstalledLoss(folder, args, site)
    report = dict(product=SOURCE, wheel=WHEEL, installed_files=files, pool=args.pool, injected_rtt_ms=args.rtt_ms,
                  harness=subprocess.check_output(["git", "-C", ROOT, "rev-parse", "HEAD"], text=True).strip(),
                  fault_source="7c7f355", ledger={}, physical={}, contracts={})
    ledger, states, checks = report["ledger"], report["physical"], report["contracts"]

    def submit_pair(phase, writer, kind, text):
        ledger[phase] = [send(lab, ingress, writer, t, payload(t, kind, text + "-" + t))
                         for t, ingress in zip(TENANTS, SITES)]
        return ledger[phase]

    with ExitStack() as stack:
        report["calibration"] = lab.start_cluster(stack)
        lab.start_apps(stack, args.pool, 1000)
        timeline = wait_pair(lab, "a")
        assert lab.voters() == list(VOTERS)
        report["postgres"] = lab.sql("a", "SHOW server_version")[0][0]
        assert lab.sql("a", "SELECT datcollate,datctype FROM pg_database WHERE datname=current_database()") == [("C", "C")]
        # Both fixture indexes must replicate along with the application and API keys.
        index_ddl(lab, "a")
        for ingress in SITES:
            until(lambda: http(lab.ports[ingress, "desk"], "GET", "/_lab_ready")[2] in ("a-app1","a-app2"),
                  "HAProxy initially serving on A", 30, lab.procs)
        created = submit_pair("replicated_create", "a", "earlier", "replicated-create")
        baseline = submit_pair("replicated_duplicate", "a", "earlier", "replicated-duplicate")
        for old, new in zip(created, baseline):
            assert old["parent"] == old["receipt"] == new["parent"] and old["receipt"] != new["receipt"]
            assert [old["duplicates"], new["duplicates"]] == [0, 1]
        report["replicated_fence"] = wait_replay(lab, "a")
        states["a_before_cut"] = physical(lab, "a")
        states["b_before_cut"] = physical(lab, "b")
        verify_rows(states["a_before_cut"], baseline)
        assert states["a_before_cut"] == states["b_before_cut"]
        checks["before_cut"] = contracts(lab, "a", states["a_before_cut"], ledger)
        wait_replay(lab, "a")
        report["streaming_before"] = wal(lab)
        assert report["streaming_before"]["senders_to_b"] == 1
        fd = stack.enter_context(private_postmaster(lab))
        cut = time.monotonic()
        lab.wal_stacks["a"].close()

        def disconnected():
            return (lab.sql("a", "SELECT count(*) FROM pg_stat_replication WHERE application_name='b'") == [(0,)]
                    and lab.sql("b", "SELECT count(*) FROM pg_stat_wal_receiver WHERE status='streaming'") == [(0,)])
        until(disconnected, "both ends disconnected", 6, lab.procs)
        report["after_cut"] = wal(lab)
        replaced = submit_pair("partition_duplicate", "a", "earlier", "lost-duplicate")
        new_rows = submit_pair("partition_new_alert", "a", "new", "lost-create")
        assert all(item["parent"] == base["parent"] and item["receipt"] != base["receipt"] and item["duplicates"] == 2
                   for item, base in zip(replaced, baseline))
        assert all(item["parent"] == item["receipt"] and item["duplicates"] == 0 for item in new_rows)
        states["a_before_fence"] = physical(lab, "a")
        states["b_before_fence"] = physical(lab, "b")
        verify_rows(states["a_before_fence"], replaced + new_rows)
        assert states["b_before_fence"] == states["b_before_cut"]
        checks["after_cut_before_fence"] = contracts(lab, "a", states["a_before_fence"], ledger)
        report["before_fence"] = wal(lab)
        report["wal_gap_bytes"] = gap_bytes(report["after_cut"], report["before_fence"])
        report["cut_to_fence_start_ms"] = elapsed(cut)
        loss = time.monotonic()
        report["fencing"] = fence(lab, fd, loss)
        until(lambda: lab.role("b", "primary"), "automatic promotion after old primary fenced", 55, lab.procs)
        new_timeline = until(lambda: promoted_timeline(lab, timeline), "new writable SQL timeline", 10, lab.procs)
        report["promotion_ms"] = elapsed(loss)
        report["timelines"] = [timeline, new_timeline]
        report["quorum"] = until(lambda: dcs_witness(lab), "both independent quorum views", 7, lab.procs)
        states["b_after_promotion"] = physical(lab, "b")
        assert states["b_after_promotion"] == states["b_before_fence"]
        for ingress in SITES:
            until(lambda: http(lab.ports[ingress, "desk"], "GET", "/_lab_ready")[2] in ("b-app1","b-app2"),
                  "HAProxy serving B after fencing", 30, lab.procs)
        # Wait for both direct worker pools to complete a post-promotion writer query.
        for route in ("app1", "app2"):
            until(lambda: http(lab.ports["b",route], "GET", "/management/gtg")[0] == 200,
                  "surviving app DB pool", 30, lab.procs)
        checks["b_before_resend"] = contracts(lab, "b", states["b_after_promotion"], ledger)
        recovered = submit_pair("recovery_resend_duplicate", "b", "earlier", "lost-duplicate")
        recreated = submit_pair("recovery_resend_new_alert", "b", "new", "lost-create")
        for live, previous, original in zip(recovered, replaced, baseline):
            assert live["parent"] == previous["parent"] and live["receipt"] not in (live["parent"], previous["receipt"], original["receipt"])
            assert live["duplicates"] == original["duplicates"] + 1 == previous["duplicates"] and live["text"] == previous["text"]
        for live, previous in zip(recreated, new_rows):
            assert live["parent"] == live["receipt"] != previous["parent"] and live["duplicates"] == 0
            assert live["text"] == previous["text"]
        states["b_after_resend"] = physical(lab, "b")
        verify_rows(states["b_after_resend"], recovered + recreated)
        checks["b_after_resend"] = contracts(lab, "b", states["b_after_resend"], ledger)
        assert all(closed_port(lab.ports["a", kind]) for kind in ("pg", "rest", "dcs"))
    report["outcome"] = "confirmed_201_receipts_lost_then_distinct_resends"
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_lab_options(parser)
    parser.add_argument("--pool", choices=("native", "pgbouncer"), required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__ or not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        parser.error("requires Linux pidfds and active checks")
    prepare_lab(parser, args, need_pgbouncer=args.pool=="pgbouncer")
    def deadline(_signal, _frame):
        raise TimeoutError("Private site-loss trial reached its five-minute bound")
    signal.signal(signal.SIGALRM, deadline)
    with TemporaryDirectory(prefix="fp-receipt-loss-") as location:
        signal.alarm(300)
        try:
            print(json.dumps(run(Path(location), args), separators=(",",":")))
        finally:
            signal.alarm(0)
