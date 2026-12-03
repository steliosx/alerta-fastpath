"""Reconcile the synthetic signed-in reads, private-node states and resent receipt IDs without services."""

from argparse import ArgumentParser
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
from uuid import UUID


SOURCE = "bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c"
WHEEL = "3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef"
TENANTS = ("east", "west")
PHASES = ("replicated_create", "replicated_duplicate", "partition_duplicate", "partition_new_alert",
          "recovery_resend_duplicate", "recovery_resend_new_alert")


def require(check, label):
    if not check:
        raise ValueError(label)


def lsn(value):
    high, low = value.split("/")
    return (int(high, 16) << 32) + int(low, 16)


def verify_election(report):
    old, new = report["timelines"]
    require(int(new, 16) > int(old, 16), "timeline did not advance")
    require(set(report["quorum"]) == {"b", "c"} and all(v["leader"] == "b" for v in report["quorum"].values()),
            "surviving quorum does not agree")
    fencing = report["fencing"]
    require(all(fencing[k] for k in ("old_supervisor_exited", "old_dcs_member_exited", "old_postmaster_exited",
                                      "old_listeners_closed")), "incomplete private fencing")
    require(0 < fencing["survivor_still_in_recovery_ms"] <= report["promotion_ms"], "fence/promotion order")
    before, cut, last = (report[key] for key in ("streaming_before", "after_cut", "before_fence"))
    require(before["senders_to_b"] == 1 and not before["synchronous_standby_names"], "original asynchronous stream")
    require(cut["senders_to_b"] == last["senders_to_b"] == 0, "stream still connected")
    require(cut["replica_receive_flushed"] == last["replica_receive_flushed"], "B flush moved in gap")
    require(lsn(last["writer_flush"]) > lsn(cut["writer_flush"]), "A flush failed to advance")
    require(lsn(last["writer_flush"]) - lsn(last["replica_receive_flushed"]) == report["wal_gap_bytes"] > 0,
            "WAL byte evidence")


def verify_ledger(ledger):
    require(tuple(ledger) == PHASES, "missing receive phase")
    all_receipts = []
    for tenant in TENANTS:
        records = []
        for phase in PHASES:
            rows = ledger[phase]
            require(len(rows) == 2 and {r["customer"] for r in rows} == set(TENANTS), "wrong accepted customers")
            records.append(next(r for r in rows if r["customer"] == tenant))
        first, old, gap, new, resend, recreate = records
        parent = first["parent"]
        require(first["receipt"] == old["parent"] == gap["parent"] == resend["parent"] == parent, "stable alert ID")
        require(new["parent"] == new["receipt"] != recreate["parent"] == recreate["receipt"], "recreated parent")
        require([r["duplicates"] for r in records] == [0, 1, 2, 0, 2, 0], "duplicate count timeline")
        require(gap["text"] == resend["text"] and gap["resource"] == resend["resource"], "duplicate resend payload")
        require(new["text"] == recreate["text"] and new["resource"] == recreate["resource"], "create resend payload")
        all_receipts.extend(r["receipt"] for r in records)
    require(len(set(all_receipts)) == 12 and all(str(UUID(x)) == x for x in all_receipts),
            "synthetic receipt collision or invalid ID")


def audit(report):
    require(report["product"] == SOURCE and report["wheel"] == WHEEL and report["installed_files"] > 100, "wheel")
    require(report["outcome"] == "confirmed_201_receipts_lost_then_distinct_resends", "qualification incomplete")
    verify_election(report)
    ledger = report["ledger"]
    verify_ledger(ledger)
    states = report["physical"]
    require(states["a_before_cut"] == states["b_before_cut"] == states["b_before_fence"] == states["b_after_promotion"],
            "surviving full row hashes differ from pre-cut state")
    initial = [PHASES[1]]
    partition = list(PHASES[2:4])
    recovered = list(PHASES[4:])
    for stage, phases in (("a_before_cut", initial), ("a_before_fence", partition), ("b_after_resend", recovered)):
        target = {r["resource"]: r for phase in phases for r in ledger[phase]}
        require(target.keys() == states[stage].keys(), "physical membership " + stage)
        for resource, row in target.items():
            actual = states[stage][resource]
            require(len(actual["row_sha256"]) == 64 and all(actual[k] == v for k, v in row.items()),
                    "physical row " + stage)
    stages = [
        ("before_cut", "a", "a_before_cut", 2),
        ("after_cut_before_fence", "a", "a_before_fence", 4),
        ("b_before_resend", "b", "b_after_promotion", 4),
        ("b_after_resend", "b", "b_after_resend", 6),
    ]
    counters = Counter()
    phase_hashes = {}
    for label, writer, store, known_phases in stages:
        case = report["contracts"][label]
        ids = {r[key] for phase in PHASES[:known_phases] for r in ledger[phase] for key in ("receipt", "parent")}
        require(ids == set(case["source_labels"]), "requested identifiers " + label)
        truths = {(r["customer"], r[key]): r for r in states[store].values() for key in ("receipt", "parent")}
        counts = Counter()
        hashes = defaultdict(set)
        for s in case["samples"]:
            tenant, ident, route, site = s["tenant"], s["lookup"], s["route"], s["site"]
            enabled = s["worker"] == writer + "-app1"
            require(s["worker"] in (writer + "-app1", writer + "-app2"), "wrong writer route")
            require(route == "desk" or s["worker"] == site + "-" + route, "wrong direct-worker identity")
            if ident == "page":
                status, query = 200, "one_page" if enabled else "counts,list"
            else:
                truth = truths.get((tenant, ident))
                status = 200 if truth else 404
                query = "" if truth and ident == truth["parent"] else "sparse" if enabled else "ordinary"
            require((s["status"], s["sql"]) == (status, query), "wrong public status or SQL path")
            require(len(s["digest"]) == 64, "body digest")
            hashes[tenant, ident].add(s["digest"])
            counts[tenant, ident, site, route] += 1
            counters["page" if ident == "page" else str(status)] += 1
        expected = {(t, ident, s, route) for t in TENANTS for ident in ids | {"page"}
                    for s, route in (("a", "desk"), ("b", "desk"), (writer, "app1"), (writer, "app2"))}
        require(counts == Counter({key: 1 for key in expected}) and all(len(x) == 1 for x in hashes.values()),
                "missing or divergent HTTP samples")
        phase_hashes[label] = hashes
    # All initially replicated links and the full page return the exact pre-cut JSON following election.
    initial = phase_hashes["before_cut"]
    require(all(hashes == phase_hashes["b_before_resend"][key] for key, hashes in initial.items()),
            "replicated response body differs after loss")
    return counters


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args()
    for path in args.files:
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt") as source:
            data = json.load(source)
        print(data["pool"], dict(audit(data)), "WAL gap", data["wal_gap_bytes"], "bytes")
