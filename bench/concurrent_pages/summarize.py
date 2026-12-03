"""Audit the million-alert refresh offers and summarize the two matched visits as CSV."""

from argparse import ArgumentParser
from collections import Counter, defaultdict
import csv
import gzip
import json
from math import ceil
from pathlib import Path
from statistics import median
import sys


WHEEL = "3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef"
EXPECTED_SCOPES = {
    "large/full": 600000, "large/earlier": 599990,
    "quiet/full": 10000, "quiet/earlier": 9999,
}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def audit(report):
    check(report["rows"] == 1000000 and report["simultaneous_tabs"] == 8, "fixture size")
    check(report["wheel_sha256"] == WHEEL, "installed wheel")
    check(report["waves"] == 12 and len(report["results"]) == 16, "trial size")
    check({name: item["total"] for name, item in report["case_oracles"].items()} == EXPECTED_SCOPES,
          "tenant/cutoff population")

    cases = {(coherent, paired, cap) for coherent in (False, True) for paired in (False, True) for cap in (0, 2)}
    cells = defaultdict(list)
    visits = []
    for visit in (1, 2):
        rows = [r for r in report["results"] if r["visit"] == visit]
        order = [(r["combined"], r["paired"], r["parallel"]) for r in rows]
        check(len(rows) == 8 and set(order) == cases, "visit configurations")
        visits.append(order)
        for config, row in zip(order, rows):
            check({load["period_s"] for load in row["loads"]} == {.25, 1.}, "offered rates")
            check(len(row["loads"]) == 2, "two loads per visit")
            check(set(row["serial_ms"]) == set(EXPECTED_SCOPES), "serial populations")
            check(all(len(values) == 4 for values in row["serial_ms"].values()), "serial samples")
            for load in row["loads"]:
                period = load["period_s"]
                check(load["duration_s"] >= period * report["waves"], "duration includes scheduled offers")
                samples = load["samples"]
                schedule = {(s["tab"], s["wave"]) for s in samples}
                expected = {(tab, wave) for tab in range(8) for wave in range(12)}
                check(schedule == expected and len(schedule) == len(samples), "missing or duplicate offer")
                outcomes = Counter(s["status"] for s in samples)
                check(outcomes == load["outcomes"], "outcome reconciliation")
                for sample in samples:
                    role = "quiet" if sample["tab"] % 2 else "large"
                    cut = "earlier" if (sample["wave"] + sample["tab"]) % 4 == 0 else "full"
                    check((sample["role"], sample["cut"]) == (role, cut), "wrong tenant/cutoff")
                    if sample["status"] == "ok":
                        oracle = report["case_oracles"][role + "/" + cut]
                        check(oracle["digest"] == sample["digest"] and sample["bytes"] > 0, "success body")
                        check(sample["finish_ms"] >= sample["begin_ms"] and sample["ms"] > 0, "request clock")
                if not (outcomes.keys() - {"ok", "skipped_busy_tab"}):
                    queries = ["combined"] if row["combined"] else ["page", "counts"]
                    check({key: stats["calls"] for key, stats in load["statements"].items()}
                          == {key: outcomes["ok"] for key in queries}, "SQL path or call count")
                if row["parallel"] == 0:
                    check(load["max_simultaneous_workers"] == 0, "unexpected parallel workers")
                cells[config + (period,)].append((row, load))
    check(visits[0] == list(reversed(visits[1])), "reversed visits")
    check(len(cells) == 16 and all(len(pair) == 2 for pair in cells.values()), "matched pairs")
    return cells


def percentile95(values):
    return round(sorted(values)[ceil(.95 * len(values)) - 1], 2) if values else None


def maybe_median(values):
    return round(median(values), 2) if values else None


def sum_available(values):
    values = list(values)
    return sum(values) if values and all(v is not None for v in values) else None


def totals(group):
    loads = [load for _, load in group]
    successes = {"large": [], "quiet": []}
    outcomes = Counter()
    skipped = Counter()
    for load in loads:
        outcomes.update(load["outcomes"])
        for sample in load["samples"]:
            if sample["status"] == "ok":
                successes[sample["role"]].append(sample["ms"])
            elif sample["status"] == "skipped_busy_tab":
                skipped[sample["role"]] += 1
    ok = outcomes["ok"]
    stats = [s for load in loads for s in load["statements"].values()]
    snapshots = sum(load["snapshots"] for load in loads)
    return dict(
        offered=sum(outcomes.values()), ok=ok, skipped_large=skipped["large"], skipped_quiet=skipped["quiet"],
        errors=sum(outcomes.values()) - ok - sum(skipped.values()),
        rps=round(ok / sum(load["duration_s"] for load in loads), 2),
        large_p50=maybe_median(successes["large"]), large_p95=percentile95(successes["large"]),
        quiet_p50=maybe_median(successes["quiet"]), quiet_p95=percentile95(successes["quiet"]),
        buffer_per_ok=round(sum(s["buffers"] for s in stats) / ok, 1) if ok else None,
        worker_max=max(load["max_simultaneous_workers"] for load in loads),
        worker_observed_pct=round(100 * sum(load["samples_with_workers"] for load in loads) / snapshots, 1),
        workers_planned=sum_available(s["workers_planned"] for s in stats),
        workers_launched=sum_available(s["workers_launched"] for s in stats),
    )


def serialize(report):
    result = []
    for (coherent, paired, parallel, period), group in sorted(audit(report).items()):
        row = dict(mode="coherent" if coherent else "split", counts="paired" if paired else "ordinary",
                   gather_cap=parallel, offered_s=8 / period)
        row.update(totals(group))
        for role in ("large", "quiet"):
            key = role + "/full"
            row[role + "_serial"] = maybe_median([ms for conf, _ in group for ms in conf["serial_ms"][key]])
            statements = [q for conf, _ in group for q in conf["serial_statements"][key].values()]
            for field in ("workers_planned", "workers_launched"):
                row[role + "_serial_" + field] = sum_available(q[field] for q in statements)
        result.append(row)
    return result


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    path = parser.parse_args().source
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt") as stream:
        data = serialize(json.load(stream))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(data[0]))
    writer.writeheader()
    writer.writerows(data)
