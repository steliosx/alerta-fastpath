"""Summarize each marked readiness window, reconcile observed SQL and HTTP, and identify route churn."""

import argparse
from collections import Counter
import gzip
import json
from pathlib import Path


def summarize(profile):
    data = profile["app_health"]
    snaps = data["snapshots"]
    problems = []
    if data["role_interval_ms"] != 500 or (data["rise"], data["fall"]) != (2, 2):
        problems.append("role settings changed")
    expected = [
        ("idle", "idle_start", "idle_end"),
        ("before", "idle_end", "before_fault"),
        ("fault_through_drain", "before_fault", "steady_start"),
        ("after", "steady_start", "steady_end"),
    ]
    windows = {}
    for phase, lower, upper in expected:
        left, right = snaps[lower], snaps[upper]
        seconds = (right["at_ms"] - left["at_ms"]) / 1000
        db_count = right["gtg_sql"] - left["gtg_sql"]
        db_ms = right["gtg_exec_ms"] - left["gtg_exec_ms"]
        worker_counts = Counter()
        for worker, counts in right["workers"].items():
            for code, n in counts.items():
                worker_counts[code] += n - left["workers"][worker].get(code, 0)
        churn = {}
        role_down = 0
        for site, routes in right["states"].items():
            for route, row in routes.items():
                down = row["down"] - left["states"][site][route]["down"]
                failed = row["failed"] - left["states"][site][route]["failed"]
                if route.startswith("writable/"):
                    role_down += down
                elif down or failed:
                    churn[site + "/" + route] = dict(down=down, failed_checks=failed)
        windows[phase] = dict(
            seconds=round(seconds, 3),
            db_readiness_calls=db_count,
            db_calls_per_second=round(db_count / seconds, 3),
            server_exec_total_ms=round(db_ms, 5),
            mean_server_exec_us=round(1000 * db_ms / db_count, 3) if db_count else None,
            http=dict(worker_counts),
            role_down=role_down,
            app_churn=churn,
        )
        if db_count != data["windows"][phase]["gtg_sql"] or worker_counts["200"] != sum(
            data["windows"][phase]["workers_200"].values()
        ):
            problems.append("snapshot deltas differ " + phase)
    idle = windows["idle"]
    if (
        idle["seconds"] < 18
        or idle["db_readiness_calls"] < 1
        or abs(idle["http"].get("200", 0) - idle["db_readiness_calls"]) > 8
        or any(v for k, v in idle["http"].items() if k != "200")
    ):
        problems.append("could not corroborate healthy typed SQL calls with workers")
    affected = {}
    for route in ("apps_a/app1", "senders_a/app2"):
        cut = profile["cut_ms"]
        restore = profile["restore_ms"]
        down = [
            entry["at_ms"]
            for entry in data["state_transitions"]
            if cut <= entry["at_ms"] <= restore
            and entry["states"]["b"][route]["status"].startswith("DOWN")
        ]
        up = [
            entry["at_ms"]
            for entry in data["state_transitions"]
            if entry["at_ms"] >= restore
            and entry["states"]["b"][route]["status"] == "UP"
        ]
        if not down or not up:
            problems.append("could not bound down/up state of remote " + route)
        affected[route] = dict(
            cut_to_first_observed_down_ms=round(min(down) - cut, 3) if down else None,
            restore_to_first_observed_up_ms=round(min(up) - restore, 3) if up else None,
        )
    if any(w["role_down"] for w in windows.values()):
        problems.append("writer role churn")
    return dict(
        interval_ms=data["interval_ms"],
        repetition=profile["repetition"],
        issues=problems,
        windows=windows,
        remote_proxy_observations=affected,
        receiver_ready_from_restore_ms=profile["restore_to_sender_ready_ms"],
        desk_first_confirmed_from_restore_ms={
            s: d["restore_to_first_new_action_complete_ms"]
            for s, d in profile["first_post_restore_desk"].items()
        },
        max_sampled_connections=profile["max_sampled_connections"],
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("report", type=Path)
    path = p.parse_args().report
    with gzip.open(path, "rt") if path.suffix == ".gz" else path.open() as f:
        report = json.load(f)
    panels = [summarize(q) for q in report["profiles"]]
    cases = [p["interval_ms"] for p in panels]
    ok = (
        report["verdict"] == "PASS"
        and cases == [500, 1000, 2000, 2000, 1000, 500]
        and not any(p["issues"] for p in panels)
    )
    print(
        json.dumps(
            dict(verdict="PASS" if ok else "INCOMPLETE_OR_FAILED", profiles=panels),
            indent=2,
        )
    )
    raise SystemExit(0 if ok else 1)
