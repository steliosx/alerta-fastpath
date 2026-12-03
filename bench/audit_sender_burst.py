"""Verify completed sender-burst JSON or JSON.gz using the Python standard library."""

import argparse
from collections import Counter, defaultdict
import gzip
from hashlib import sha256
import json
from math import ceil
from pathlib import Path


def require(value, detail):
    if not value:
        raise ValueError(detail)


def verify_arm(arm, params):
    label = arm["pool"] + "/" + arm["layout"]

    def check(value, message):
        require(value, f"{label}: {message}")

    check(arm["verdict"] == "PASS" and all(arm["gates"].values()), "runtime gate")
    copies = arm["receipts"]
    n = params["events_per_burst"] * params["bursts"]
    check(len(copies) == n + ceil(n / params["duplicate_every"]), "offered copies")
    groups = defaultdict(list)
    for copy in copies:
        groups[copy["receipt"]["provider_id"]].append(copy)
    check(len(groups) == n, "offered provider receipts")
    for items in groups.values():
        check([item["copy"] for item in items] in ([0], [0, 1]), "duplicate source ordinal")
        check(all(item["receipt"] == items[0]["receipt"] for item in items), "immutable source receipt")

    states = Counter(item["state"] for item in copies)
    check(set(states) <= {"accepted", "queue_full"}, "uncertain or rejected HTTP writes")
    accepted = [item for item in copies if item["state"] == "accepted"]
    check(all(item["http_status"] == 201 and item["offered_ms"] <= item["queued_ms"] <= item["left_queue_ms"]
              <= item["dispatch_ms"] <= item["finished_ms"] for item in accepted), "accepted HTTP/timing evidence")
    check(all(item["dispatch_ms"] is None and item["queued_ms"] is None for item in copies
              if item["state"] == "queue_full"), "overflow reached dispatch")
    check(len({item["server_receipt"] for item in accepted}) == len(accepted), "server receipt reuse")
    starts = min(item["offered_ms"] for item in copies)
    ends = max(item["finished_ms"] or item["offered_ms"] for item in copies)
    q = arm["queue"]
    check(q["offered"] == len(copies) and q["http_accepted"] == q["client_admitted"] == len(accepted)
          and q["states"] == dict(states) and q["pending_at_end"] == 0, "queue accounting")
    check(q["max_waiting_jobs"] == max(item["depth_after_enqueue"] for item in accepted) <= params["queue_depth"],
          "FIFO depth")
    check(q["peak_oldest_waiting_ms"] == round(max(item["left_queue_ms"] - item["queued_ms"] for item in accepted), 3)
          and q["peak_oldest_unfinished_ms"] == round(max(item["finished_ms"] - item["offered_ms"] for item in accepted), 3)
          and q["accepted_per_second"] == round(1000 * len(accepted) / (ends - starts), 3), "FIFO age/rate")

    stored = arm["final_rows"]
    check(stored["columns"] == ["id", "tenant", "resource", "provider_receipt", "provider_sent_utc",
                                "duplicates", "last_server_receipt", "history_entries"], "stored row contract")
    rows = stored["rows"]
    digest = sha256(json.dumps(rows, separators=(",", ":"), ensure_ascii=True).encode()).hexdigest()
    check(stored["sha256_by_site"] == {"a": digest, "b": digest}, "A/B row digests")
    by_provider = defaultdict(list)
    for copy in accepted:
        by_provider[copy["receipt"]["provider_id"]].append(copy)
    check(len(rows) == len(by_provider) == len({row[0] for row in rows}) == len({row[3] for row in rows}), "alert IDs")
    for alert, tenant, resource, provider, sent, dup, last, history in rows:
        deliveries = by_provider.get(provider, [])
        check(len(deliveries) == dup + 1 and last in {item["server_receipt"] for item in deliveries} and history >= 1,
              "durable receipt/duplicates/history")
        check(all((item["alert_id"], item["receipt"]["tenant"], item["receipt"]["resource"],
                   item["receipt"]["source_sent_utc"]) == (alert, tenant, resource, sent) for item in deliveries),
              "durable tenant/ID/timestamp")
    ledger = arm["receiver_persistence"]
    check(ledger["confirmed_accepted_copies"] == len(accepted) and not ledger["errors"]
          and ledger["uncertain_applied_copies"] == 0 and ledger["stored_duplicate_copies"] == len(accepted) - len(rows)
          and ledger["distinct_stored_receipts"] == len(rows), "receiver rollup")
    check(arm["other_tenant_404"] == {"east": True, "west": True}, "cross-tenant HTTP reads")
    obs = [s for s in arm["wal_samples"] if s["site"] == "a" and s.get("in_recovery") is False]
    check(0 < max(s["app_backends"] for s in obs) == arm["observer"]["max_observed_app_backends"] <= arm["role_cap"] == 4,
          "backend observation")
    gaps = [link["behind_bytes"] for s in obs for link in s.get("wal", [])
            if link["state"] == "streaming" and link["behind_bytes"] is not None]
    check(arm["observer"]["max_observed_replay_gap_bytes"] == max(gaps), "sampled WAL gap")

    desks = arm["desk_samples"]
    check(len({d["id"] for d in desks}) == len(desks) and
          all(d["confirmed"] and d["accepted"] and d["get_status"] == d["put_status"] == 200 for d in desks), "desk ACKs")
    persisted = arm["desk_persistence"]["a"]
    check(persisted == arm["desk_persistence"]["b"] and persisted["confirmed"] == persisted["accepted"] == len(desks)
          and not persisted["invalid_ids"] and not persisted["accepted_lost_ids"], "desk durability")
    timing = {}
    for site in ("a", "b"):
        samples = sorted(d["total_ms"] for d in desks if d["desk"] == site and d["sent_ms"] < ends
                         and d["sent_ms"] + d["total_ms"] > starts)
        metrics = arm["desks_overlapping_burst"][site]["confirmed_latency_ms"]
        check(len(samples) == metrics["n"] > 0 and samples[-1] == metrics["max"], "desk overlap")
        for percent, minimum in ((50, 1), (95, 20), (99, 100)):
            key = f"p{percent}"
            if len(samples) >= minimum:
                check(metrics[key] == samples[ceil(len(samples) * percent / 100) - 1], f"desk {site} {key}")
            else:
                check(key not in metrics, f"sparse desk {site} {key}")
        timing[site] = metrics
    return {"pool": arm["pool"], "layout": arm["layout"], "offered": len(copies), "full": states["queue_full"],
            "confirmed": len(accepted), "unique": len(rows), "copies_per_second": q["accepted_per_second"],
            "queue_peak_ms": q["peak_oldest_waiting_ms"], "unfinished_peak_ms": q["peak_oldest_unfinished_ms"],
            "desks": timing, "observed_backends": arm["observer"]["max_observed_app_backends"],
            "sampled_replay_gap_bytes": max(gaps)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", type=Path, nargs="+")
    args = parser.parse_args()
    for path in args.reports:
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt", encoding="utf8") as source:
            data = json.load(source)
        require(data["schema"] == 2 and not data.get("incomplete_arm"), "expected complete schema 2 evidence")
        arms = data["arms"]
        require(arms and len({(a["pool"], a["layout"]) for a in arms}) == len(arms), "missing or repeated arms")
        print(json.dumps({"source": data["source"], "layout_order": data["parameters"]["layout_order"],
                          "pool_order": data["parameters"]["pool_order"],
                          "arms": [verify_arm(a, data["parameters"]) for a in arms]}, indent=2))


if __name__ == "__main__":
    main()
