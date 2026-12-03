"""Verify saved physical duplicate/replay results with no database or application dependencies."""

import argparse
import gzip
import json
from pathlib import Path


def position(value):
    a, b = value.split("/")
    return int(a, 16) * 2**32 + int(b, 16)


def require(value, message):
    if not value:
        raise ValueError(message)


def check_case(case, count):
    samples = case["wal_samples"]
    start = position(case["primary_start_insert"])
    end = position(case["primary_end_insert"])
    fence = position(case["primary_flush_fence"])
    require(case["generated_wal_bytes"] == end - start > 0 and start < fence <= end, "invalid generated WAL")
    times = [s["ms"] for s in samples]
    require(times == sorted(times), "observation clock moved backwards")
    for field in ("inserted", "flushed", "received", "replayed"):
        series = [position(s[field]) for s in samples]
        require(series == sorted(series), f"{field} moved backwards")
    for field, gap in (("received", "receive"), ("replayed", "replay")):
        gaps = [max(0, position(s["flushed"]) - position(s[field])) for s in samples]
        require(gaps == [s[f"{gap}_gap_bytes"] for s in samples], f"incorrect {gap} position delta")
        require(max(gaps) == case[f"peak_sampled_{gap}_gap_bytes"], f"incorrect {gap} peak")
        first = next((i for i, s in enumerate(samples) if position(s[field]) >= fence), None)
        require(first is not None, f"fence was never {field}")
        bounds = [
            round(max(0, v - case["last_http_ms"]), 3)
            for v in (times[first - 1] if first else 0, times[first])
        ]
        require(bounds == case["fence_after_last_http_ms"][field], f"incorrect {field} delay from last HTTP")
    ids = case["confirmed_receive_ids"]
    require(
        len(ids) == len(set(ids)) == len(case["http_ms"]) == case["confirmed_http201"] == count,
        "HTTP receipts",
    )
    before, after = case["baseline_state"], case["matched_final_state"]
    require(
        set(before) == set(after) == {"east", "west"}
        and before["west"] == after["west"]
        and case["tenant_denials"] == 2,
        "tenant control changed",
    )
    require(
        before["east"]["id"] == after["east"]["id"]
        and before["east"]["id"] != before["west"]["id"]
        and before["east"]["history_sha256"] == after["east"]["history_sha256"]
        and before["east"]["depth"] == after["east"]["depth"] == case["depth"],
        "target identity/history changed",
    )
    require(
        before["east"]["duplicate_count"] == 2
        and after["east"]["duplicate_count"] == count + 2
        and after["east"]["last_receive_id"] == ids[-1]
        and before["east"]["last_receive_id"] not in ids,
        "persisted count or final receive ID",
    )
    return (case["arm"], case["receiver"], case["depth"])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("reports", nargs="+", type=Path)
    args = p.parse_args()
    orders = []
    inputs = set()
    for path in args.reports:
        reader = gzip.open if path.suffix == ".gz" else open
        with reader(path, "rt", encoding="utf-8") as f:
            data = json.load(f)
        require(
            data["schema"] == 1 and data["async_streaming"] and data["physical_members"] == 2,
            "wrong topology",
        )
        require(
            all(
                abs(v - data["downstream_kib_s"]) <= data["downstream_kib_s"] * 0.15
                for v in data["calibration"]["downstream_kib_s"]
            ),
            "unqualified bandwidth",
        )
        echo = data["calibration"]["median_echo_ms"]
        require(
            abs(echo["shaped"] - echo["direct"] - data["configured_rtt_ms"]) <= 12,
            "unqualified propagation delay",
        )
        cases = [check_case(c, data["requests_per_case"]) for c in data["results"]]
        require(
            len(cases) == 8
            and set(cases)
            == {
                (a, r, d) for a in ("baseline", "candidate") for r in ("generic", "zabbix") for d in (1, 100)
            },
            "missing or repeated case",
        )
        orders.append(cases)
        inputs.add(
            tuple(
                data[k]
                for k in (
                    "control",
                    "candidate",
                    "fixture",
                    "requests_per_case",
                    "postgres",
                    "downstream_kib_s",
                    "configured_rtt_ms",
                )
            )
        )
        print(
            f"{path.name}: {len(cases)} cases, {sum(c['confirmed_http201'] for c in data['results'])} HTTP receipts, both member fences checked"
        )
    if len(orders) == 2:
        require(orders[0] == list(reversed(orders[1])) and len(inputs) == 1, "orders or inputs do not match")


if __name__ == "__main__":
    main()
