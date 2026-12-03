"""Recompute the PostgreSQL 18/19 single-primary first-page scale comparison with the standard library."""
from collections import defaultdict
from hashlib import md5, sha256
from itertools import islice, product
import gzip
import json
import math
from pathlib import Path
from statistics import median
from uuid import UUID


RESULTS = Path(__file__).resolve().parent / "results"
APPLICATION = "8a3dc6ee93218a8cb7a207516fdb227d637d58c6"
CLEAN = "a0be0ffa4f7372f307619789d9c9368a830cfe72"
ORIGINAL = "8fa127ef187ad0edeb93167f2855d5fc7a229537"
WHEEL = "a676bb433b4457a6cbc59188743ff2b451abb158f4e2f2bbb7f8aa5c4f23e081"
ROLES = ("large", "quiet", "missing")
CASES = {f"{role}/{n}" for role in ROLES for n in (10, 100)}


def check(condition, description):
    if not condition:
        raise ValueError(description)


def seed_check(seed, rows):
    expected_schema = dict.fromkeys(("id", "customer", "severity", "status"), "text")
    expected_schema["last_receive_time"] = "timestamp without time zone"
    check(seed["schema"] == expected_schema, "initial schema")
    check(seed["distributions"] == [
        ["large", "critical", "open", rows // 100],
        ["large", "normal", "open", rows * 59 // 100],
        ["other", "normal", "open", rows * 39 // 100],
        ["quiet", "normal", "open", rows // 100],
    ], "seeded tenant and severity distribution")
    ids = {}
    for role, allowed_residues in (("large", range(60)), ("quiet", (98,))):
        indices = (i for i in range(rows, 0, -1) if i % 100 in allowed_residues)
        identifiers = (str(UUID(bytes=md5(f"pool-{i}".encode(), usedforsecurity=False).digest()))
                       for i in islice(indices, 100))
        ids[role] = sha256("\n".join(identifiers).encode()).hexdigest()
    check(ids == seed["top_ids_sha256"], "seeded top-100 ID order")


def plan_nodes(node):
    check(isinstance(node["Node Type"], str), "plan node")
    check(node["Actual Rows"] >= 0 and node["Actual Loops"] >= 0, "actual plan counters")
    yield node
    for child in node["children"]:
        yield from plan_nodes(child)


def inspect(path, version, rows, driver):
    data = json.loads(gzip.decompress(path.read_bytes()))
    check(data["application"] == APPLICATION and data["driver"] == driver, "source revisions")
    check(data["postgres"].startswith(f"postgres (PostgreSQL) {version}."), "PostgreSQL version")
    check((data["rows"], data["variant"], data["paired"], data["wheel_sha256"]) ==
          (rows, "scalar", False, WHEEL), "size, SQL shape, flags, or wheel")
    if driver == CLEAN:
        seed_check(data["seed"], rows)
    check(data["site_loaders"] == dict.fromkeys(("model", "record", "backend"),
                                                {"ordinary_counts": 1, "combined": 0}),
          "site hooks must retain the two-statement path")
    digests = data["http_digests"]
    check(digests.keys() == CASES and all(len(bytes.fromhex(h)) == 32 for h in digests.values()),
          "HTTP response digests by scope and page size")
    bare_db, bare_rel, *bare_limits = data["physical_size_and_limits"]["False"]
    indexed_db, indexed_rel, *indexed_limits = data["physical_size_and_limits"]["True"]
    check(bare_limits == indexed_limits == ["32MB", "4MB", "2"], "shared buffers, work memory, parallelism")
    check(indexed_db > bare_db > bare_rel > 0 and indexed_db > indexed_rel > bare_rel, "database and alert sizes")
    arms = set(product((1, 2), (False, True), (0, 50), (False, True)))
    times, accesses = defaultdict(list), defaultdict(list)
    for arm in data["runs"]:
        rep, indexed, rtt, on = (arm[k] for k in ("repeat", "indexed", "rtt_ms", "combined"))
        arms.remove((rep, indexed, rtt, on))
        check(arm["statements"] == dict(ordinary_counts=0 if on else 24, combined=24 if on else 0),
              "observed SQL path")
        check(arm["samples_ms"].keys() == CASES, "required scopes and page sizes")
        for case, samples in arm["samples_ms"].items():
            check(len(samples) == 4 and all(math.isfinite(t) and t > 0 for t in samples), "measured calls")
            times[indexed, rtt, case, on].extend(samples)
        for scenario, old, new in (("open-to-closed", 1, 0), ("closed-to-open", 0, 1)):
            nrows = old if on else new
            check(arm["concurrent"][scenario] == dict(rows=nrows, count_distribution_total=old,
                  reported_total=old if nrows else 0, fresh_page_total=new), "forced committed status change")
        check(arm["plans"].keys() == (set(ROLES) if not rtt else set()), "native explain coverage")
        for role, statements in arm["plans"].items():
            check(statements.keys() == ({"combined"} if on else {"counts", "list"}), "plan statement shape")
            blocks, elapsed = 0, 0
            scans = set()
            for record in statements.values():
                root = record["plan"]
                check(record["ms"] > 0 and root["Actual Loops"] == 1, "executed root")
                elapsed += record["ms"]
                blocks += root["Shared Hit Blocks"] + root["Shared Read Blocks"]
                for node in plan_nodes(root):
                    if node["Actual Loops"] and (node["Node Type"] == "Seq Scan" or "Index Name" in node):
                        scans.add(node.get("Index Name", node["Node Type"]))
            check(scans and blocks > 0, "query accessed its underlying relation")
            accesses[indexed, role, on].append((blocks, elapsed, scans))
    check(not arms and sum(map(len, times.values())) == 384, "all arms sampled")
    return data, times, accesses


def main():
    original_digests = []
    for pg in (18, 19):
        path = RESULTS / f"2026-12-03-page-scale-original-pg{pg}-100000.json.gz"
        original, _, _ = inspect(path, pg, 100000, ORIGINAL)
        original_digests.append(original["http_digests"])
    for rows in (100000, 1000000):
        cross_version = []
        for pg in (18, 19):
            path = RESULTS / f"2026-12-03-page-scale-pg{pg}-{rows}.json.gz"
            data, times, accesses = inspect(path, pg, rows, CLEAN)
            cross_version.append(data["http_digests"])
            print(f"\n{data['postgres']}; {rows:,} alerts; 384 timed HTTP pages; 32 status flips")
            print(f"alert bytes without/with desk indexes: "
                  f"{data['physical_size_and_limits']['False'][1]:,} / {data['physical_size_and_limits']['True'][1]:,}")
            print("indexes  RTT  desk/size       median HTTP ms: split -> combined")
            for indexed, rtt, case in product((False, True), (0, 50), sorted(CASES)):
                a, b = (median(times[indexed, rtt, case, on]) for on in (False, True))
                print(f"{str(indexed):7} {rtt:3}  {case:12} {a:8.2f} -> {b:8.2f}")
            print("native page-10 EXPLAIN across both repeats (median hit+read blocks and executed scans)")
            for indexed, role in product((False, True), ROLES):
                paths = []
                for on in (False, True):
                    plans = accesses[indexed, role, on]
                    blocks = median(p[0] for p in plans)
                    scans = ",".join(sorted(set().union(*(p[2] for p in plans))))
                    paths.append(f"{blocks:g} blocks [{scans}]")
                print(f"{str(indexed):7} {role:7} " + " -> ".join(paths))
        check(cross_version[0] == cross_version[1], f"{rows:,} response digests differ by PostgreSQL major")
        if rows == 100000:
            check(all(h == cross_version[0] for h in original_digests), "original/repaired fixture response parity")


if __name__ == "__main__":
    main()
