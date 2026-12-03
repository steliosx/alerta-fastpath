"""Recompute HTTP distributions and the prepared SQL diagnostics from the published raw JSON."""
from collections import Counter
import gzip
import json
import math
from pathlib import Path
from statistics import median
import sys


def stats(values):
    ordered = sorted(values)
    return {"n": len(values), "p50_ms": round(median(values), 3), "p95_ms": ordered[math.ceil(len(values)*.95)-1] if len(values)>=20 else None}


def summarize(data):
    if data["status"] != "COMPLETE":
        raise ValueError("A partial matrix cannot be reported as complete")
    summary = {"harness": data["harness"], "postgres": data["postgres"], "pgbouncer": data["pgbouncer"], "populations": {}}
    for pop in data["populations"]:
        cells = {}; diagnostics = {}
        result = {"http": cells, "prepared": diagnostics}
        summary["populations"][pop["population"]] = result
        result["open_total"] = sum(n for _, s, n in pop["distribution"] if s == "open")
        result["all"] = sum(n for _, _, n in pop["distribution"])
        for transport in ("direct","transaction"):
            for case in pop["visits"][0]["transport"][transport]["reads"]:
                key = f"{transport}/{case}"
                cells[key] = {}
                for has_index, layout in ((False, "existing"),(True, "partial")):
                    visits = [v for v in pop["visits"] if v["indexed"] == has_index]
                    samples = [t for v in visits for t in v["transport"][transport]["reads"][case]["ms"]]
                    results = stats(samples)
                    plans = next(v["transport"][transport]["actual_http_plans"][case] for v in visits if "actual_http_plans" in v["transport"][transport])
                    results["partial_index_plan"] = {k: v["plan"]["open_index"] for k,v in plans.items()}
                    cells[key][layout] = results
            for k,v in pop["diagnostics"]["cells"][transport].items():
                if k == "reassignment":
                    result["reassignment"] = v
                    continue
                rows = v["samples"]; groups = {}
                for r in rows[v["warmup"]:]:
                    groups.setdefault(r["role"]+"/"+r["status"],[]).append(r)
                points={}
                for role_status, runs in groups.items():
                    plan = next(r["explain"] for r in runs if "explain" in r)
                    points[role_status] = dict(stats([r["ms"] for r in runs]), partial_index=plan["open_index"],
                                               hits=plan["shared_hits"], reads=plan["shared_reads"])
                diagnostics[transport+"/"+k] = {"measured":points, "after_eight":[rows[7]["generic_plans"],rows[7]["custom_plans"]],
                                                 "last_count_before_explain":[rows[-1]["generic_plans"],rows[-1]["custom_plans"]],
                                                 "backends_observed":len(Counter(r["pid"] for r in rows))}
    return summary


if __name__ == "__main__":
    path=Path(sys.argv[1])
    with (gzip.open(path,"rt") if path.suffix==".gz" else path.open()) as stream:
        print(json.dumps(summarize(json.load(stream)), indent=2))
