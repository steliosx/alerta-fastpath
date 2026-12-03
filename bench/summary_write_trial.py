"""Measure what a writer waits when a trigger keeps the per-alert severity count.

The summary trial showed the read gain of the lab table lab_alert_severity and its
cost in WAL bytes. It did not measure time. This trial gives concurrent pgbench
clients a fixed number of single-statement commits against two databases with the
same start: "plain" and "counted" (with the table and its trigger). The commits are
the two history writes of the summary trial: a duplicate that adds no entry and an
append of one severity entry. Each arm starts from a new clone of one seed, runs
with synchronous_commit on and off, and must pass counts that prove that every
commit took effect. The report has p50 and p95 for each kind of commit.
"""

import argparse
import json
import math
import os
from pathlib import Path
import shutil
from statistics import median
import subprocess
import sys
import tempfile

if __package__:
    from .summary_trial import (COUNT_CHECK, COUNT_TABLE, HISTORY_LIMIT, ROOT, SIZES, count_table_facts,
                                fixture_sql, source_identity)
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))  # Isolated mode does not add the script's folder.
    from summary_trial import (COUNT_CHECK, COUNT_TABLE, HISTORY_LIMIT, ROOT, SIZES, count_table_facts,
                               fixture_sql, source_identity)

PORT = 17443  # Unix socket in a new private directory for each invocation
ARMS = ("plain", "counted")
ORDER = ("plain", "counted", "counted", "plain")  # Each arm is first one time and last one time
COMMIT_MODES = ("on", "off")
WEIGHTS = {"duplicate": 4, "append": 1}  # pgbench takes the scripts in this order; its log numbers them from 0
SEED = 20261203
STEPS = 1000000000  # Range of the number that makes an appended entry's id and time

# The statements of summary_trial.duplicate_sql() and append_sql(). The alert id is built
# with ||, so that no quoted text has a variable in it.
DUPLICATE = f"""\\set i random(1, :rows)
UPDATE alerts
   SET duplicate_count = duplicate_count + 1, repeat = true,
       history = ('{{}}'::history[] || history)[1:{HISTORY_LIMIT}]
 WHERE id = md5('desk-' || :i)::uuid::text;
"""

APPEND = f"""\\set i random(1, :rows)
\\set step random(1, {STEPS})
UPDATE alerts
   SET history = (ARRAY[ROW(md5('append-' || :i || '-' || :step)::uuid::text, event, 'critical', 'open', '2',
                       'appended', 'severity', timestamp '2025-06-01' + :step * interval '1 second', NULL, NULL)::history] || history)[1:{HISTORY_LIMIT}],
       duplicate_count = duplicate_count + 1
 WHERE id = md5('desk-' || :i)::uuid::text;
"""
SCRIPTS = {"duplicate": DUPLICATE, "append": APPEND}

STATE = """
SELECT (SELECT COALESCE(sum(duplicate_count), 0) FROM alerts),
       (SELECT count(*) FROM alerts, unnest(history) h WHERE h.text = 'appended'),
       (SELECT COALESCE(max(cardinality(history)), 0) FROM alerts),
       pg_current_wal_insert_lsn()
"""


def percentile(values, share):
    """Nearest rank: the smallest value with at least 'share' of the values at or below it."""
    ordered = sorted(values)
    return ordered[math.ceil(share * len(ordered)) - 1]


def parse_log(text, clients, transactions):
    """Latencies in microseconds for each script number of a pgbench per-transaction log.

    A line is: client, transaction number, time in microseconds, script number, and the
    completion time in seconds and microseconds. A line with another shape, a time that is
    not a number (pgbench writes 'failed' or 'skipped' there), or another number of lines
    than clients times transactions is refused.

    The transaction numbers of each client must be 'transactions' different numbers in one
    run without a gap, with the same first number (0 or 1) for all clients. Then a line
    that is in the log two times in place of another line is refused, although the number
    of lines is correct.
    """
    by_script, per_client = {}, {}
    for line in text.splitlines():
        fields = line.split()
        if len(fields) != 6 or not all(field.isdigit() for field in fields):
            raise RuntimeError(f"Unexpected line in the pgbench log: {line[:80]!r}")
        client, number, micros, script = (int(field) for field in fields[:4])
        by_script.setdefault(script, []).append(micros)
        per_client.setdefault(client, []).append(number)
    if sorted(per_client) != list(range(clients)) or {len(v) for v in per_client.values()} != {transactions}:
        raise RuntimeError(f"The pgbench log does not have {transactions} commits for each of {clients} clients")
    first = min(min(numbers) for numbers in per_client.values())
    expected = list(range(first, first + transactions))
    if first not in (0, 1) or any(sorted(numbers) != expected for numbers in per_client.values()):
        raise RuntimeError("The pgbench log does not have each transaction number of each client exactly one time")
    return by_script


def latency_facts(micros):
    return {"commits": len(micros), "p50_ms": percentile(micros, 0.50) / 1000,
            "p95_ms": percentile(micros, 0.95) / 1000, "mean_ms": sum(micros) / len(micros) / 1000}


def verify_arm(name, before, after, by_script, total):
    """Every commit of the log must be in the database: one more duplicate_count for each
    commit, and one appended entry for each commit of the append script."""
    names = list(WEIGHTS)
    if sorted(by_script) != list(range(len(names))):
        raise RuntimeError(f"{name}: the log has script numbers {sorted(by_script)}, not one for each script")
    counts = {names[number]: len(values) for number, values in by_script.items()}
    if after["duplicates"] - before["duplicates"] != total:
        raise RuntimeError(f"{name}: duplicate_count grew by {after['duplicates'] - before['duplicates']}, not by {total}")
    appended = after["appended"] - before["appended"]
    if appended != counts["append"]:
        raise RuntimeError(f"{name}: {appended} appended entries for {counts['append']} append commits; "
                           "the script numbers of the log are not in the order of the scripts, or an entry was lost")
    if after["longest"] >= HISTORY_LIMIT:
        raise RuntimeError(f"{name}: a history reached the limit, so the appended entries cannot be counted")
    return counts


def summarize(runs):
    """For each commit mode and kind of commit: the median over the runs of each arm, and counted over plain."""
    summary = {}
    for mode in COMMIT_MODES:
        summary[mode] = {}
        for kind in WEIGHTS:
            cell = {}
            for arm in ARMS:
                chosen = [run["latency"][kind] for run in runs if run["synchronous_commit"] == mode and run["arm"] == arm]
                cell[arm] = {"runs": len(chosen), "median_p50_ms": median(c["p50_ms"] for c in chosen),
                             "median_p95_ms": median(c["p95_ms"] for c in chosen)}
            cell["counted_over_plain_p50"] = cell["counted"]["median_p50_ms"] / cell["plain"]["median_p50_ms"]
            cell["counted_over_plain_p95"] = cell["counted"]["median_p95_ms"] / cell["plain"]["median_p95_ms"]
            summary[mode][kind] = cell
    return summary


def run_write_trial(sql, clone, drop, pgbench, *, rows, clients, transactions, repetitions):
    """Run every arm of every repetition on a new clone and verify it. 'pgbench' returns the log text."""
    runs = []
    total = clients * transactions

    def state(db):
        duplicates, appended, longest, lsn = sql(db, STATE).split("|")
        return {"duplicates": int(duplicates), "appended": int(appended), "longest": int(longest), "lsn": lsn}

    block = 0
    for repetition in range(repetitions):
        for mode in COMMIT_MODES:
            # The four arms of one block get the same random workload; each block gets another.
            seed = SEED + block
            block += 1
            for position, arm in enumerate(ORDER):
                name = f"r{repetition}_{mode}_{position}_{arm}"
                clone(arm, name)
                try:
                    if arm == "counted":
                        count_table_facts(sql(name, COUNT_CHECK))
                    sql(name, "CHECKPOINT")
                    before = state(name)
                    by_script = parse_log(pgbench(name, mode, seed), clients, transactions)
                    after = state(name)
                    counts = verify_arm(name, before, after, by_script, total)
                    if arm == "counted" and count_table_facts(sql(name, COUNT_CHECK)) != rows:
                        raise RuntimeError(f"{name}: the count table does not have one row for each alert")
                    wal = int(sql(name, f"SELECT pg_wal_lsn_diff('{after['lsn']}', '{before['lsn']}')"))
                    names = list(WEIGHTS)
                    runs.append({
                        "repetition": repetition, "synchronous_commit": mode, "position": position, "arm": arm,
                        "seed": seed, "commits": counts, "wal_bytes": wal,
                        "latency": {names[number]: latency_facts(values) for number, values in sorted(by_script.items())},
                    })
                finally:
                    drop(name)
    return {
        "rows": rows, "clients": clients, "transactions_per_client": transactions, "repetitions": repetitions,
        "weights": WEIGHTS, "order_of_arms": ORDER,
        "method": "One analyzed seed and one copy of it with the lab table and its trigger. Each arm of each "
                  "repetition is a new clone of one of the two, so every arm starts from the same data, and is "
                  "dropped after its checks. One CHECKPOINT, then one pgbench process (one thread, simple query "
                  "mode, one seed for the four arms of a repetition and commit mode, a fixed number of "
                  "commits for each client) runs the two scripts with the "
                  "given weights. Latency is pgbench's time for one script, from its per-transaction log. "
                  "Percentiles are nearest rank. An arm counts only if the log has every commit, "
                  "duplicate_count grew by the number of commits, the appended entries are the append "
                  "commits, and a recount agrees with the count table.",
        "limits": "Clients, pgbench and the server share one host and its CPUs. No reads run beside the writes. "
                  "A trigger stands in for application code. Alerts are chosen at random, so two clients can "
                  "wait for the same row. With synchronous_commit on, the flush of the WAL can be most of the "
                  "time and hide the trigger; with it off, the number is not what a sender waits. "
                  "'cluster_filesystem' names the file system of the cluster: on tmpfs or ramfs the flush "
                  "goes to memory, so 'on' is then not the wait on a disk, and the two modes can be equal. WAL bytes "
                  "here include page images after the checkpoint, unlike the summary trial. A p95 of a few "
                  "hundred commits is one run's value; compare the medians over the runs.",
        "summary": summarize(runs),
        "runs": runs,
    }


def lab(directory, args):
    pgdir = Path(
        os.environ.get("FASTPATH_PG_BINDIR")
        or subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
    )
    env = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "LANG", "LC_ALL", "LD_LIBRARY_PATH", "TZ")}
    env.update(PGHOST=str(directory), PGPORT=str(PORT))

    def cmd(name, *rest, extra=None, **kw):
        binary = str(pgdir / name)
        if name in ("psql", "createdb", "dropdb", "pgbench") and not Path(binary).is_file():
            binary = shutil.which(name) or binary
        return subprocess.run(
            [binary, *map(str, rest)], cwd=directory, env=dict(env, **(extra or {})), check=True, text=True,
            capture_output=True, timeout=900, **kw
        ).stdout.strip()

    def sql(db, statement):
        return cmd("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db, input=statement)

    def clone(arm, name):
        cmd("createdb", "-T", "seed" if arm == "plain" else "seed_counted", name)

    def drop(name):
        cmd("dropdb", "--if-exists", name)

    scripts = []
    for kind, weight in WEIGHTS.items():
        path = directory / f"{kind}.sql"
        path.write_text(SCRIPTS[kind])
        scripts += ["-f", f"{path}@{weight}"]

    def pgbench(name, mode, seed):
        prefix = directory / f"log_{name}"
        cmd("pgbench", f"--random-seed={seed}", "-n", "-c", args.clients, "-j", 1, "-t", args.transactions,
            "-D", f"rows={args.rows}", "-l", f"--log-prefix={prefix}", *scripts, name,
            extra={"PGOPTIONS": f"-c synchronous_commit={mode}"})
        logs = sorted(directory.glob(f"log_{name}.*"))
        if len(logs) != 1:
            raise RuntimeError(f"pgbench wrote {len(logs)} log files, not 1")
        text = logs[0].read_text()
        logs[0].unlink()
        return text

    init = ["--no-locale", "--encoding=UTF8", "--auth-local=peer", "--auth-host=reject", "-D", directory / "pg"]
    if os.environ.get("FASTPATH_PG_SHAREDIR"):
        init += ["-L", os.environ["FASTPATH_PG_SHAREDIR"]]
    cmd("initdb", *init)
    # Page images and the flush at commit stay as a real server has them. Autovacuum is off
    # so that it does not run in one arm and not in the other.
    cmd("pg_ctl", "-D", directory / "pg", "-l", directory / "pg.log", "-w", "-o",
        f"-h '' -p {PORT} -k {directory} -c max_connections={args.clients + 8} -c shared_buffers=128MB -c autovacuum=off",
        "start")
    try:
        cmd("createdb", "seed")
        cmd("psql", "-Xq", "-v", "ON_ERROR_STOP=1", "-d", "seed", "-f", ROOT / "alerta" / "sql" / "schema.sql")
        sql("seed", fixture_sql(args.rows))
        sql("seed", "VACUUM ANALYZE alerts")
        cmd("createdb", "-T", "seed", "seed_counted")
        sql("seed_counted", COUNT_TABLE)
        sql("seed_counted", "VACUUM ANALYZE lab_alert_severity")
        report = run_write_trial(sql, clone, drop, pgbench, rows=args.rows, clients=args.clients,
                                 transactions=args.transactions, repetitions=args.repetitions)
        report.update(
            schema=1,
            cluster_filesystem=subprocess.run(["stat", "-f", "-c", "%T", str(directory / "pg")],
                                              capture_output=True, text=True).stdout.strip() or None,
            harness=source_identity(ROOT, ROOT, None),
            postgres=cmd("postgres", "--version"),
            pgbench=cmd("pgbench", "--version"),
            scripts=SCRIPTS,
        )
        return report
    finally:
        cmd("pg_ctl", "-D", directory / "pg", "-m", "fast", "-w", "stop")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable-local", action="store_true", required=True)
    parser.add_argument("--rows", type=int, choices=SIZES, default=1000)
    parser.add_argument("--clients", type=int, choices=(1, 2, 4, 8), default=4)
    parser.add_argument("--transactions", type=int, choices=(100, 250, 500, 1000), default=250,
                        help="Commits for each client in each arm")
    parser.add_argument("--repetitions", type=int, choices=(1, 2, 3, 5), default=3)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="fp-summary-write-") as directory:
        print(json.dumps(lab(Path(directory), args), separators=(",", ":")))


if __name__ == "__main__":
    main()
