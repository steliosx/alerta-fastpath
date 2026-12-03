"""Inspect the real direct-commit, DCS and operator traces and compare the journal to each final ledger."""

import argparse
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path


def observe(profile, journal):
    issues = []
    marks = profile["marks"]
    rows = profile["samples"]
    lost = profile["additional_voter"]

    def check(value, issue):
        if not value:
            issues.append(issue)

    def key(r):
        return json.dumps(r, sort_keys=True, separators=(",", ":"))

    check(
        Counter(map(key, rows)) == Counter(map(key, journal)),
        "incremental sample journal mismatch",
    )
    by_id = {r["receipt"]["id"]: r["receipt"] for r in rows if r["kind"] == "ack"}
    canaries = {r["token"]: r for r in rows if r["kind"] == "direct"}
    check(
        2 * len({r["sequence"] for r in canaries.values()}) == len(canaries),
        "unpaired direct samples",
    )
    check(
        len(by_id) == sum(r["kind"] == "ack" for r in rows),
        "reused operator action target",
    )
    dcsgood = [r for r in rows if r["kind"] == "dcs" and r["ok"]]
    check(
        len({r["cluster"] for r in dcsgood}) == 1
        and profile["final_voters"] == ["a", "b", "c"],
        "cluster identity or voter membership changed",
    )
    members = {s: {r["member"] for r in dcsgood if r["site"] == s} for s in "abc"}
    check(
        all(len(v) == 1 for v in members.values())
        and len(set.union(*members.values())) == 3,
        "voter identity changed or duplicated",
    )
    actual = {s: dict(profile["canary_rows"][s]) for s in "ab"}
    confirmed = {k for k, v in canaries.items() if v["committed"]}
    check(
        actual["a"] == actual["b"] and confirmed <= set(actual["a"]) <= set(canaries),
        "committed direct token absent or unexpected token present",
    )
    check(
        all(canaries[k]["site"] == v for k, v in actual["a"].items()),
        "canary stored with wrong site",
    )
    counts = Counter()
    bad = []
    for site in "ab":
        db = {row[0]: tuple(row[1:]) for row in profile["desk_rows"][site]}
        check(set(db) == set(by_id), "missing desk target on " + site)
        for ident, r in by_id.items():
            applied = db.get(ident) == ("west", "ack", 1, 2)
            untouched = db.get(ident) == ("west", "open", 0, 1)
            if not (applied or untouched) or (r["accepted"] and not applied):
                bad.append(ident)
            if site == "a":
                counts[
                    "accepted"
                    if r["accepted"]
                    else "uncertain_applied"
                    if applied
                    else "unapplied"
                ] += 1
    check(
        not bad and profile["desk_rows"]["a"] == profile["desk_rows"]["b"],
        "operator receipts cannot be reconciled",
    )
    windows = {}
    key_for = {
        "direct": "committed",
        "role": "primary",
        "dcs": "ok",
        "ack": "ok",
        "queue": "ok",
    }

    def complete_rows(kind, site, start, end):
        return [
            r
            for r in rows
            if r["kind"] == kind
            and r["site"] == site
            and start <= r["start_ms"] <= r["end_ms"] <= end
        ]

    for phase, start, end in (
        ("witness_only", marks["witness_off"], marks["stop_data_voter"]),
        ("minority", marks["data_voter_off"], marks["restore_data_voter"]),
        (
            "minority_tail",
            marks["restore_data_voter"] - 10000,
            marks["restore_data_voter"],
        ),
        ("restoration", marks["restore_data_voter"], marks["restore_witness"]),
        ("both_restored", marks["witness_recovered"], marks["stop"]),
    ):
        windows[phase] = {}
        for kind, k in key_for.items():
            windows[phase][kind] = {}
            for s in "abc" if kind == "dcs" else "ab":
                samples = complete_rows(kind, s, start, end)
                hits = [r for r in samples if r[k]]
                fails = [r for r in samples if not r[k]]
                windows[phase][kind][s] = dict(
                    observed=len(samples),
                    successful=len(hits),
                    first_success_ms=round(min(r["end_ms"] for r in hits) - start, 3)
                    if hits
                    else None,
                    last_success_ms=round(max(r["end_ms"] for r in hits) - start, 3)
                    if hits
                    else None,
                    first_unsuccessful_ms=round(
                        min(r["end_ms"] for r in fails) - start, 3
                    )
                    if fails
                    else None,
                    errors=dict(
                        Counter(
                            (
                                r.get("sqlstate")
                                or r.get("error")
                                or str(
                                    r.get(
                                        "status", r.get("receipt", {}).get("put_status")
                                    )
                                )
                            )
                            for r in fails
                        )
                    ),
                )
    for s in "ab":
        for channel in ("direct", "ack"):
            x = windows["minority_tail"][channel][s]
            check(
                x["observed"] >= 2 and not x["successful"],
                f"{s} still admitted {channel} in minority tail",
            )
    return dict(
        verdict="PASS"
        if not issues and profile["audit"]["verdict"] == "PASS"
        else "FAIL",
        issues=issues,
        lost_voters="c+" + lost,
        final_primary=profile["final_primary"],
        timelines=[profile["initial_timeline"], profile["final_timeline"]],
        matched_journal_samples=len(rows),
        direct_committed=len(confirmed),
        direct_without_returned_commit=len(set(actual["a"]) - confirmed),
        operator_effects=dict(counts),
        windows=windows,
    )


def read(path):
    return gzip.open(path, "rt") if path.suffix == ".gz" else path.open()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("report", type=Path)
    p.add_argument("journal", type=Path)
    args = p.parse_args()
    with read(args.report) as r, read(args.journal) as j:
        report = json.load(r)
        grouped = defaultdict(list)
        active = None
        for line in j:
            e = json.loads(line)
            if e["kind"] == "phase" and e["label"] == "start":
                active = e["arm"]
            elif e["kind"] == "sample":
                grouped[active].append(e["sample"])
            elif e["kind"] == "completed":
                active = None
    results = [observe(p, grouped[p["additional_voter"]]) for p in report["profiles"]]
    ok = (
        report["verdict"] == "PASS"
        and len(results) == 2
        and all(r["verdict"] == "PASS" for r in results)
    )
    print(
        json.dumps(
            dict(verdict="PASS" if ok else "INCOMPLETE_OR_FAILED", profiles=results),
            indent=2,
        )
    )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
