"""Recompute desk write, provider receipt, and sampled restoration evidence from a saved shift."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime
import gzip
import json
from pathlib import Path


def load(path):
    return gzip.open(path, "rt") if path.suffix == ".gz" else path.open()


def audit(summary, entries):
    by_kind = defaultdict(list)
    for r in entries:
        by_kind[r["kind"]].append(r)
    if summary.get("verdict") not in ("PASS", "FAIL"):
        return dict(verdict="INCOMPLETE", records=dict(Counter(e["kind"] for e in entries)))
    errors = []
    acks = by_kind["desk_receipt"] + by_kind["cutover_desk_receipt"]
    sends = by_kind["sender_receipt"]
    checkpoints = [round(r["elapsed_ms"] / 1000, 3) for r in by_kind["progress"]]
    if len({a["id"] for a in acks}) != len(acks):
        errors.append("reused desk target")
    rows = defaultdict(list)
    for r in by_kind["replayed_rows"]:
        key = (r["lane"], r["site"])
        if len(rows[key]) != r["offset"]:
            errors.append("missing or reordered database row records")
        rows[key].extend(r["rows"])
    for lane in ("desk_acks", "sender_receipts"):
        if not rows[lane, "a"] or rows[lane, "a"] != rows[lane, "b"]:
            errors.append("members differ in " + lane)
    desk_by_id = {row[0]: tuple(row[1:]) for row in rows["desk_acks", "a"]}
    accepted_acks = unconfirmed_acks_applied = 0
    if set(desk_by_id) != {a["id"] for a in acks}:
        errors.append("desk target membership")
    for a in acks:
        actual = desk_by_id.get(a["id"])
        if actual not in (("west", "ack", 1, 2), ("west", "open", 0, 1)):
            errors.append("invalid scoped desk history")
        if a["accepted"]:
            accepted_acks += 1
            if actual != ("west", "ack", 1, 2):
                errors.append("accepted desk acknowledgement missing")
        elif actual == ("west", "ack", 1, 2):
            unconfirmed_acks_applied += 1
    by_provider = defaultdict(list)
    for d in sends:
        by_provider[d["receipt"]["provider_id"]].append(d)
    stored = {row[3]: row for row in rows["sender_receipts", "a"]}
    if set(stored) - set(by_provider) or len(stored) != len(rows["sender_receipts", "a"]):
        errors.append("multiple or unsolicited provider rows")
    ids = [s["server_receipt"] for s in sends if s["state"] == "accepted"]
    if len(ids) != len(set(ids)):
        errors.append("repeated server receive id")
    ambiguous_copies = successful_copies = 0
    for ident, copies in by_provider.items():
        accepted = [c for c in copies if c["state"] == "accepted"]
        successful_copies += len(accepted)
        uncertain = [c for c in copies if c["state"] in ("unexpected_response", "uncertain")]
        row = stored.get(ident)
        if not row:
            if accepted:
                errors.append("accepted provider receipt missing")
            continue
        source = copies[0]["receipt"]
        count = 1 + row[5]
        if (
            row[1:3] != [source["tenant"], source["resource"]]
            or row[4] != source["source_sent_utc"]
            or row[7] < 1
            or not len(accepted) <= count <= len(accepted) + len(uncertain)
            or any(c["alert_id"] != row[0] for c in accepted)
            or (not uncertain and row[6] not in {c["server_receipt"] for c in accepted})
        ):
            errors.append("mismatched provider effect")
        ambiguous_copies += count - len(accepted)
    shifts = []
    for cut in summary["switches"]:
        by_site = {}
        for site in ("a", "b"):
            route = lambda site_name: site_name + "-app1"
            reached = [
                a
                for a in acks
                if a["desk"] == site
                and a["confirmed"]
                and a["put_app"] == a["get_app"] == route(cut["to"])
                and a["sent_ms"] >= cut["requested_ms"]
            ]
            if not reached:
                errors.append("new writer never confirmed at " + site)
                continue
            completed = lambda a: a["sent_ms"] + a["total_ms"]
            new = min(map(completed, reached))
            previous = [
                completed(a)
                for a in acks
                if a["desk"] == site
                and a["confirmed"]
                and a["get_app"] == a["put_app"] == route(cut["from"])
                and completed(a) < new
            ]
            interrupted = [
                a
                for a in acks
                if a["desk"] == site
                and not a["confirmed"]
                and a["sent_ms"] <= new
                and completed(a) >= cut["requested_ms"]
            ]
            by_site[site] = dict(
                request_to_first_confirmed_new_ms=round(new - cut["requested_ms"], 3),
                last_confirmed_old_to_first_confirmed_new_ms=round(new - max(previous), 3)
                if previous
                else None,
                failed_or_ambiguous_ack_observations=len(interrupted),
            )
        shifts.append(dict(direction=cut["from"] + "->" + cut["to"], ingress=by_site))
    start = by_kind["workload_start"][0]["utc"]
    finished = by_kind["finished"][-1]["utc"]
    wall = (datetime.fromisoformat(finished) - datetime.fromisoformat(start)).total_seconds()
    if min(wall, summary["active_seconds"]) < summary["configured_seconds"]:
        errors.append("wall time too short")
    if not checkpoints or checkpoints[-1] < summary["configured_seconds"] - 1:
        errors.append("incomplete progress timeline")
    return dict(
        verdict="FAIL" if errors or summary["verdict"] != "PASS" else "PASS",
        mismatches=dict(Counter(errors)),
        configured_seconds=summary["configured_seconds"],
        wall_seconds=wall,
        checkpoints_seconds=checkpoints,
        accepted_desk_acks=accepted_acks,
        ambiguous_desk_acks_applied=unconfirmed_acks_applied,
        confirmed_sender_copies=successful_copies,
        ambiguous_sender_copies_applied=ambiguous_copies,
        distinct_stored_receipts=len(stored),
        extra_duplicate_copies=sum(r[5] for r in stored.values()),
        sampled_transitions=shifts,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("summary", type=Path)
    p.add_argument("journal", type=Path)
    args = p.parse_args()
    with load(args.summary) as summary, load(args.journal) as log:
        result = audit(json.load(summary), [json.loads(line) for line in log if line.strip()])
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result["verdict"] == "PASS" else 1)
