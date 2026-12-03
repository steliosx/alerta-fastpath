"""Audit a finished workload whose original outer wrapper failed after flushing the physical ledgers."""

import argparse
from collections import Counter
from datetime import datetime
import json
from pathlib import Path

from audit_ha_shift_long import audit, load
from ha_shift_long import phase_of, report_phases


def recover(wrapper, entries):
    def kind(name):
        return [r for r in entries if r["kind"] == name]

    started = kind("workload_start")
    finished = kind("finished")
    cuts = kind("switch_complete")
    errors = kind("incomplete")
    physical = kind("replayed_rows")
    if not (
        wrapper.get("verdict") == "INCOMPLETE"
        and len(started) == len(finished) == len(errors) == 1
        and len(cuts) == 2
        and entries.index(finished[0]) < entries.index(errors[0])
        and {(r["lane"], r["site"]) for r in physical}
        == {(lane, site) for lane in ("desk_acks", "sender_receipts") for site in ("a", "b")}
        and all(entries.index(r) < entries.index(finished[0]) for r in physical)
    ):
        raise ValueError(
            "Need one completed workload with both physical row sets and a later unsuccessful wrapper exit"
        )
    start = started[0]
    end = finished[0]
    rows = kind("request")
    observations = kind("health")
    independent = audit(
        dict(
            verdict=end["verdict"],
            configured_seconds=start["configured_seconds"],
            active_seconds=end["active_seconds"],
            switches=cuts,
        ),
        entries,
    )
    epochs = report_phases(rows, observations, cuts)
    all_ok = all(
        v["errors"] == 0 and v["ok"] >= 20
        for p in ("A1", "B", "A2")
        for x in epochs[p]["channels"].values()
        for v in x.values()
    )
    routes = all(epochs[p]["successful_wrong_routes"] == 0 for p in ("A1", "B", "A2"))
    budgets = [
        sum(state["app_connections"] for state in o["sites"].values())
        for o in observations
        if set(o["sites"]) == {"a", "b"} and all("app_connections" in s for s in o["sites"].values())
    ]
    healthy_roles = all(
        epochs[p]["async_streaming_samples"] == epochs[p]["observations"] > 0
        and epochs[p]["worker_probes"] == {"ok": 4 * epochs[p]["observations"]}
        for p in ("A1", "B", "A2")
    )
    for o in observations:
        phase = phase_of(o["at_ms"], o["end_ms"], cuts)
        if phase in ("A1", "B", "A2"):
            leader = "b" if phase == "B" else "a"
            healthy_roles &= set(o["sites"]) == {"a", "b"} and all(
                s.get("in_recovery") is (site != leader) and s.get("role_limit") == 4
                for site, s in o["sites"].items()
            )
    ticks = kind("progress")
    actual_counts = {
        "requests": len(rows),
        "health_snapshots": len(observations),
        "sender_copies": len(kind("sender_receipt")),
        "desk_acks": len(kind("desk_receipt")) + len(kind("cutover_desk_receipt")),
    }
    covered = bool(ticks) and all(ticks[-1][k] == v for k, v in actual_counts.items())
    whole_time = all(
        (
            end["active_seconds"] >= start["configured_seconds"],
            covered and ticks[-1]["elapsed_ms"] >= start["configured_seconds"] * 1000,
        )
    )
    timeline_chain = [start["initial_timeline"], *[s["timeline_after"] for s in cuts]]
    promotions = (
        [(c["from"], c["to"]) for c in cuts] == [("a", "b"), ("b", "a")]
        and all(c["patroni_http"] == 200 and c["voters"] == ["a", "b", "c"] for c in cuts)
        and start["voters"] == ["a", "b", "c"]
        and all(int(new, 16) > int(old, 16) for old, new in zip(timeline_chain, timeline_chain[1:]))
    )
    work_ok = (
        all(end["gates"].values())
        and independent["verdict"] == "PASS"
        and all_ok
        and routes
        and healthy_roles
        and bool(budgets) and max(budgets) <= 4
        and whole_time
        and promotions
    )
    return dict(
        original_wrapper_verdict=wrapper["verdict"],
        outer_cleanup="FAILED",
        error_type=errors[0]["error_type"],
        workload_verdict="PASS" if work_ok else "FAIL",
        workload_finished_record=end["verdict"],
        start_utc=start["utc"],
        finished_utc=end["utc"],
        active_seconds=end["active_seconds"],
        configured_seconds=start["configured_seconds"],
        elapsed_until_wrapper_error_seconds=(
            datetime.fromisoformat(errors[0]["utc"])
            - datetime.fromisoformat(end["utc"])
        ).total_seconds(),
        postgres=start["postgres"],
        application=start["application"],
        calibration_ms=start["calibration_ms"],
        source_gates=end["gates"],
        epochs=epochs,
        timeline_chain=timeline_chain,
        final_checkpoint_counts_confirmed=covered,
        steady_physical_roles_and_readiness=healthy_roles,
        max_across_complete_connection_samples=max(budgets, default=None),
        complete_connection_samples=len(budgets),
        total_by_kind=dict(Counter(r["kind"] for r in entries)),
        audited_rows=independent,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("wrapper_summary", type=Path)
    p.add_argument("journal", type=Path)
    args = p.parse_args()
    with load(args.wrapper_summary) as f, load(args.journal) as j:
        result = recover(json.load(f), [json.loads(l) for l in j])
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result["workload_verdict"] == "PASS" else 1)
