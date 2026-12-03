"""Verify committed and pending effects independently from the raw two-member app-link trial."""

import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path


def audit(profile):
    errors = []

    def check(condition, label):
        if not condition:
            errors.append(label)

    desks = profile["raw_desk_attempts"]
    by_id = {d["id"]: d for d in desks}
    desk_rows = profile["member_desk_rows"]
    check(desk_rows["a"] == desk_rows["b"], "desk rows diverged")
    check(len(by_id) == len(desks) == len(desk_rows["a"]), "desk target multiplicity")
    confirmed = ambiguous_actions = 0
    for ident, tenant, status, count, length in desk_rows["a"]:
        d = by_id.get(ident, {})
        applied = (tenant, status, count, length) == ("west", "ack", 1, 2)
        untouched = (tenant, status, count, length) == ("west", "open", 0, 1)
        check(applied or untouched, "unexpected alert history")
        check(
            bool(d) and (not d.get("accepted") or applied),
            "successful ACK has no matching effect",
        )
        if d.get("confirmed"):
            check(
                d.get("accepted")
                and applied
                and d["put_app"] == d["get_app"] == "a-app1",
                "confirmed desk action did not use reserved writer worker",
            )
            confirmed += 1
        elif not d.get("accepted") and applied:
            ambiguous_actions += 1
    held_id = profile.get("held_desk_target")
    if held_id:
        check(
            held_id in by_id
            and not by_id[held_id]["accepted"]
            and [held_id, "west", "ack", 1, 2] in desk_rows["a"],
            "withheld 200 lost or applied more than once",
        )
    senders = profile["member_sender_rows"]
    check(senders["a"] == senders["b"], "sender rows diverged")
    attempts = defaultdict(list)
    for attempt in profile["raw_deliveries"]:
        attempts[attempt["receipt"]["provider_id"]].append(attempt)
    rows = {r[3]: r for r in senders["a"]}
    check(
        len(rows) == len(senders["a"]) and set(rows) == set(attempts),
        "provider identity multiplicity",
    )
    deliberate = profile["withheld_sender_provider_id"]
    pending = set()
    held_count = local_count = 0
    for ident, items in attempts.items():
        accepted = [item for item in items if item["state"] == "accepted"]
        row = rows.get(ident)
        if row is None:
            continue
        source = items[0]["receipt"]
        check(
            row[1:5]
            == [source["tenant"], source["resource"], ident, source["source_sent_utc"]]
            and row[5] == 0
            and row[7] >= 1,
            "provider row does not contain exactly one aligned effect",
        )
        check(
            all(
                it["alert_id"] == row[0]
                and it["server_receipt"] == row[6]
                and it["app"] == "a-app2"
                for it in accepted
            ),
            "201 did not name stored alert/receipt and reserved sender",
        )
        if ident == deliberate:
            check(
                len(items) == 1 and not accepted and source["site"] == "b",
                "withheld 201 repeated or reported to client",
            )
            held_count += 1
        elif source["site"] == "b":
            check(
                len(items) == 2
                and len(accepted) == 1
                and items[0]["state"] != "accepted"
                and items[1] in accepted,
                "pending provider did not complete once after reconnect",
            )
            pending.add(ident)
        else:
            check(
                source["site"] == "a" and len(accepted) == len(items) == 1,
                "local provider failed",
            )
            local_count += 1
    canonical = profile.get("canonical_effects_before_reconnect")
    if canonical is not None:
        check(set(canonical) == pending | {deliberate}, "canonical lookup membership")
        check(
            all(k in canonical and canonical[k] is None for k in pending)
            and deliberate in rows
            and canonical.get(deliberate) == rows[deliberate][0],
            "canonical lookup classified applied/pending incorrectly",
        )
    check(
        len(pending) == profile["pending_before_drain"]
        and local_count == 2
        and held_count == 1,
        "provider cohort counts",
    )
    check(
        profile["held_upstream_status"] == {"app1": 200, "app2": 201},
        "unexpected controlled upstream status",
    )
    check(
        len(set(profile["timeline"])) == 1
        and all(v == ["a", "b", "c"] for v in profile["voters"]),
        "writer epoch or witness quorum changed",
    )
    for o in profile["role_samples"]:
        check(
            o.get("in_recovery") == (o["site"] == "b"),
            "unexpected sampled database role",
        )
    for site, decoy in profile["decoys"].items():
        check(decoy == [["east", "open", 1]], "changed decoy at " + site)
    check(
        profile["verdict"] == "PASS" and all(profile["gates"].values()),
        "failed driver gate",
    )
    return dict(
        layout=profile["layout"],
        repetition=profile["repetition"],
        verdict="FAIL" if errors else "PASS",
        reconciled_provider_ids=len(rows),
        returned_201_effects=len(pending) + local_count,
        withheld_201_effects=held_count,
        replayed_pending=len(pending),
        confirmed_desk_actions=confirmed,
        uncertain_desk_actions_applied=ambiguous_actions,
        issues=sorted(set(errors)),
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("report", type=Path)
    path = p.parse_args().report
    with gzip.open(path, "rt") if path.suffix == ".gz" else path.open() as f:
        report = json.load(f)
    results = [audit(r) for r in report["profiles"]]
    ok = (
        report["verdict"] == "PASS"
        and bool(results)
        and all(r["verdict"] == "PASS" for r in results)
    )
    print(
        json.dumps(
            dict(verdict="PASS" if ok else "INCOMPLETE_OR_FAILED", profiles=results),
            indent=2,
        )
    )
    raise SystemExit(0 if ok else 1)
