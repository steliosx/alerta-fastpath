"""Measure operator service and direct commits during staged loss of only disposable etcd voters."""

import argparse
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from dataclasses import asdict
from http.client import HTTPException
import json
from pathlib import Path
import subprocess
import secrets
from tempfile import TemporaryDirectory
from threading import Barrier, Event
import time

import psycopg2
from ha_capacity import (
    ack,
    add_lab_options,
    check_tenant,
    elapsed,
    prepare_lab,
    stored_desk_effects,
    wait_pair,
    wait_replay,
)
from ha_sender_burst import PROFILE
from ha_shift_long import APP, Journal, export_app, scoped_read
from ha_topology import HOST, ROOT, SITES, VOTERS, Topology, http, until
from pool_matrix import row_id

PER_SITE = 500
DECOY = row_id(2 * PER_SITE + 1)


class VoterLab(Topology):
    def __init__(self, directory, args):
        super().__init__(
            directory,
            args,
            reserve_workers=True,
            inbound_profile=PROFILE,
            application_root=export_app(directory),
        )
        self.secret["canary"] = secrets.token_hex(24)
        self.voter_args = {}
        self.active_voters = {}

    def run(self, stack, name, argv, env=None):
        super().run(stack, name, argv, env)
        if name in {"etcd-" + v for v in VOTERS}:
            site = name[-1]
            self.voter_args[site] = list(argv)
            self.active_voters[site] = self.procs[-1]

    def interrupt_voter(self, site):
        proc = self.active_voters[site]
        if proc is None or proc.poll() is not None:
            raise RuntimeError("Owned voter is not active")
        proc.terminate()
        proc.wait(timeout=12)
        self.procs.remove(proc)
        self.active_voters[site] = None

    def restore_voter(self, stack, site):
        if self.active_voters[site] is not None:
            raise RuntimeError("Voter already active")
        argv = self.voter_args[site]
        datadir = Path(argv[argv.index("--data-dir") + 1])
        expected = self.root / ("etcd-" + site)
        if datadir != expected or not (datadir / "member" / "wal").is_dir():
            raise RuntimeError(
                "Refusing to restore without the original owned WAL directory"
            )
        super().run(
            stack,
            "restored-etcd-" + site,
            [*argv, "--initial-cluster-state", "existing"],
        )
        self.active_voters[site] = self.procs[-1]


def dcs(lab, site):
    key = b64encode(b"/fastpath-lab/read-only-quorum-probe").decode()
    try:
        code, data, _ = http(
            lab.ports[site, "dcs"],
            "POST",
            "/v3/kv/range",
            {"key": key, "serializable": False},
            timeout=1.2,
        )
        h = (data or {}).get("header", {})
        return dict(
            ok=code == 200 and bool(h.get("cluster_id")) and bool(h.get("member_id")),
            status=code,
            cluster=h.get("cluster_id"),
            member=h.get("member_id"),
            term=h.get("raft_term"),
        )
    except (OSError, HTTPException) as exc:
        return dict(ok=False, error=type(exc).__name__)


def role(lab, site):
    try:
        code, _, _ = http(lab.ports[site, "rest"], "GET", "/primary", timeout=1.2)
        return dict(primary=code == 200, status=code)
    except (OSError, HTTPException) as exc:
        return dict(primary=False, error=type(exc).__name__)


def direct(lab, site, sequence, zero, barrier):
    token = f"{site}-{sequence:04}"
    barrier.wait(timeout=3)
    r = dict(
        site=site,
        sequence=sequence,
        token=token,
        start_ms=elapsed(zero),
        committed=False,
        in_recovery=None,
    )
    try:
        with closing(
            psycopg2.connect(
                dbname="fastpath",
                host=HOST,
                port=lab.ports[site, "pg"],
                user="fp_quorum_probe",
                password=lab.secret["canary"],
                connect_timeout=2,
                application_name="direct-quorum-canary",
                options="-c statement_timeout=1500 -c lock_timeout=1000",
            )
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_is_in_recovery()")
                r["in_recovery"] = cur.fetchone()[0]
                cur.execute(
                    "INSERT INTO lab_quorum_canary(token,site) VALUES (%s,%s) RETURNING token",
                    (token, site),
                )
                if cur.fetchone() != (token,):
                    raise ValueError("Wrong returned canary token")
                conn.commit()
                r["committed"] = True
    except psycopg2.Error as exc:
        r.update(error=type(exc).__name__, sqlstate=exc.pgcode)
    r["end_ms"] = elapsed(zero)
    return r


def drive(lab, key, zero, stop, journal):
    records = []
    acks = []

    def log(kind, site, start, result):
        row = dict(kind=kind, site=site, start_ms=start, end_ms=elapsed(zero), **result)
        records.append(row)
        journal.record("sample", sample=row)

    def serve(site, item):
        tenant = "west" if site == "a" else "east"
        for sequence in range(PER_SITE):
            if stop.is_set():
                break
            start = elapsed(zero)
            if item == "dcs":
                log("dcs", site, start, dcs(lab, site))
            elif item == "role":
                log("role", site, start, role(lab, site))
            elif item == "desk":
                read = scoped_read(
                    lab, site, tenant, lab.sender_keys[tenant], "queue", zero
                )
                log(
                    "queue",
                    site,
                    start,
                    dict(ok=read["ok"], status=read["status"], app=read["app"]),
                )
                entry = ack(
                    lab,
                    site,
                    key,
                    row_id(1 + sequence + (site == "b") * PER_SITE),
                    zero,
                )
                acks.append(entry)
                log(
                    "ack",
                    site,
                    entry.sent_ms,
                    dict(ok=entry.confirmed, receipt=asdict(entry)),
                )
            stop.wait(0.65)

    def canaries():
        with ThreadPoolExecutor(2) as direct_jobs:
            for sequence in range(PER_SITE):
                if stop.is_set():
                    break
                barrier = Barrier(2)
                jobs = [
                    direct_jobs.submit(direct, lab, s, sequence, zero, barrier)
                    for s in SITES
                ]
                for job in jobs:
                    row = job.result()
                    row["kind"] = "direct"
                    records.append(row)
                    journal.record("sample", sample=row)
                stop.wait(0.65)

    pool = ThreadPoolExecutor(8)
    tasks = [pool.submit(canaries)]
    tasks.extend(pool.submit(serve, s, "dcs") for s in VOTERS)
    tasks.extend(
        pool.submit(serve, s, kind) for s in SITES for kind in ("role", "desk")
    )
    return pool, tasks, records, acks


def counts(samples, start, end):
    results = {}
    for kind in ("direct", "role", "queue", "ack", "dcs"):
        key = {"direct": "committed", "role": "primary"}.get(kind, "ok")
        results[kind] = {}
        for site in VOTERS if kind == "dcs" else SITES:
            rows = [
                r
                for r in samples
                if r["kind"] == kind
                and r["site"] == site
                and start <= r["start_ms"]
                and r["end_ms"] <= end
            ]
            good = [r for r in rows if r[key]]
            results[kind][site] = dict(
                n=len(rows),
                ok=len(good),
                first_ms=min((r["end_ms"] for r in good), default=None),
                last_ms=max((r["end_ms"] for r in good), default=None),
            )
    return results


def verify(report):
    records = report["samples"]
    marks = report["marks"]
    lost = report["additional_voter"]
    remaining = "b" if lost == "a" else "a"
    spans = {
        "healthy": ("start", "stop_witness"),
        "witness_only": ("witness_off", "stop_data_voter"),
        "minority_total": ("data_voter_off", "restore_data_voter"),
        "two_voters_recovered": ("majority_recovered", "restore_witness"),
        "all_recovered": ("witness_recovered", "stop"),
    }
    windows = {
        label: counts(records, marks[a], marks[b]) for label, (a, b) in spans.items()
    }
    windows["minority_final_ten_seconds"] = counts(
        records, marks["restore_data_voter"] - 10000, marks["restore_data_voter"]
    )
    gates = {}

    def total(w, lane, site):
        return windows[w][lane][site]["n"]

    def ok(w, lane, site):
        return windows[w][lane][site]["ok"]

    def stable(w, lane, site, expect):
        n = total(w, lane, site)
        return n >= 2 and (ok(w, lane, site) == n if expect else ok(w, lane, site) == 0)

    full = ("healthy", "all_recovered")
    two = ("witness_only", "two_voters_recovered")
    gates["linearizable_quorum"] = all(
        stable(w, "dcs", s, True) for w in full for s in VOTERS
    ) and all(stable(w, "dcs", s, s != "c") for w in two for s in VOTERS)
    gates["witness_only_continues_beyond_ttl"] = marks["stop_data_voter"] - marks[
        "witness_off"
    ] >= 24000 and all(
        stable("witness_only", lane, s, True)
        for lane in ("ack", "queue")
        for s in SITES
    )
    gates["operator_restored"] = all(
        stable(w, lane, s, True)
        for w in (*full, "two_voters_recovered")
        for lane in ("ack", "queue")
        for s in SITES
    )
    gates["initial_writer_accepted_directly"] = all(
        stable(w, "direct", s, s == "a")
        for w in ("healthy", "witness_only")
        for s in SITES
    )
    gates["stable_final_writer"] = all(
        stable(w, "direct", s, s == report["final_primary"])
        for w in ("two_voters_recovered", "all_recovered")
        for s in SITES
    )
    late = "minority_final_ten_seconds"
    gates["no_quorum_in_minority_tail"] = all(
        stable(late, "dcs", s, False) for s in VOTERS
    )
    gates["no_writable_postgres_in_minority_tail"] = all(
        stable(late, "direct", s, False) for s in SITES
    )
    gates["no_routed_writes_in_minority_tail"] = all(
        stable(late, "ack", s, False) for s in SITES
    )
    rounds = {}
    for r in records:
        if r["kind"] == "direct":
            rounds.setdefault(r["sequence"], []).append(r)
    gates["no_pair_both_committed"] = all(
        len(pair) == 2
        and len({r["site"] for r in pair}) == 2
        and sum(r["committed"] for r in pair) <= 1
        for pair in rounds.values()
    )
    committed = {
        r["token"] for r in records if r["kind"] == "direct" and r["committed"]
    }
    attempts = {r["token"] for r in records if r["kind"] == "direct"}
    rows = report["canary_rows"]
    stored = {r[0] for r in rows["a"]}
    gates["direct_receipts_match"] = (
        rows["a"] == rows["b"]
        and committed <= stored <= attempts
        and len(stored) == len(rows["a"])
        and all(r[0].startswith(r[1] + "-") for r in rows["a"])
    )
    claims = {r["receipt"]["id"]: r["receipt"] for r in records if r["kind"] == "ack"}
    a_rows = report["desk_rows"]
    by_id = {r[0]: r[1:] for r in a_rows["a"]}
    bad = []
    uncertain = []
    for ident, d in claims.items():
        row = tuple(by_id.get(ident, ()))
        applied = row == ("west", "ack", 1, 2)
        untouched = row == ("west", "open", 0, 1)
        if not (applied or untouched) or (d["accepted"] and not applied):
            bad.append(ident)
        if not d["accepted"] and applied:
            uncertain.append(ident)
    gates["operator_receipts_match"] = (
        a_rows["a"] == a_rows["b"] and not bad and set(claims) == set(by_id)
    )
    gates["untouched_control"] = all(
        tuple(report["decoy"][s][0]) == ("east", "open", 1) for s in SITES
    )
    return dict(
        verdict="PASS" if all(gates.values()) else "FAIL",
        gates=gates,
        windows=windows,
        direct_committed=len(committed),
        direct_stored_without_returned_commit=sorted(stored - committed),
        operator_accepted=sum(bool(r["accepted"]) for r in claims.values()),
        operator_confirmed=sum(bool(r["confirmed"]) for r in claims.values()),
        ambiguous_operator_acks_applied=uncertain,
        sampled_direct_rounds=len(rounds),
        sole_remaining_voter=remaining,
    )


def arm(path, args, lost, journal):
    path.mkdir()
    lab = VoterLab(path, args)
    marks = {}
    with ExitStack() as stack:
        calibration = lab.start_cluster(stack)
        key = lab.start_apps(stack, "native", 2 * PER_SITE + 1)
        lab.sql(
            "a",
            "CREATE ROLE fp_quorum_probe LOGIN CONNECTION LIMIT 2 PASSWORD %s",
            (lab.secret["canary"],),
        )
        lab.sql(
            "a",
            "CREATE TABLE lab_quorum_canary(token text PRIMARY KEY, site text NOT NULL)",
        )
        lab.sql("a", "GRANT INSERT,SELECT ON lab_quorum_canary TO fp_quorum_probe")
        wait_replay(lab, "a")
        check_tenant(lab, key, DECOY, "a")
        initial = wait_pair(lab, "a")
        zero = time.monotonic()
        stop = Event()

        def mark(name):
            marks[name] = elapsed(zero)
            journal.record("phase", arm=lost, label=name, ms=marks[name])

        mark("start")
        pool, tasks, records, acks = drive(lab, key, zero, stop, journal)
        try:
            time.sleep(8)
            mark("stop_witness")
            lab.interrupt_voter("c")
            mark("witness_off")
            time.sleep(25)
            mark("stop_data_voter")
            lab.interrupt_voter(lost)
            mark("data_voter_off")
            time.sleep(43)
            mark("restore_data_voter")
            lab.restore_voter(stack, lost)

            def restored():
                fresh = counts(records, elapsed(zero) - 5500, elapsed(zero))
                return all(
                    fresh["ack"][s]["ok"]
                    and fresh["queue"][s]["ok"]
                    and fresh["dcs"][s]["ok"]
                    for s in SITES
                )

            until(
                restored,
                "two voters and both authenticated desks restored",
                65,
                lab.procs,
            )
            mark("majority_recovered")
            time.sleep(8)
            mark("restore_witness")
            lab.restore_voter(stack, "c")
            until(lab.voters, "all original voters recovered", 35, lab.procs)
            mark("witness_recovered")
            time.sleep(8)
            mark("stop")
        finally:
            stop.set()
            pool.shutdown(wait=True)
        for t in tasks:
            t.result()
        leaders = [s for s in SITES if lab.role(s, "primary")]
        if len(leaders) != 1:
            raise RuntimeError(
                "Cannot fence replay without exactly one reported final writer"
            )
        final = leaders[0]
        timeline = wait_pair(lab, final)
        fence = wait_replay(lab, final)
        check_tenant(lab, key, DECOY, final)
        data = dict(
            additional_voter=lost,
            marks=marks,
            initial_timeline=initial,
            final_timeline=timeline,
            final_primary=final,
            calibration=calibration,
            final_voters=lab.voters(),
            wal_fence=fence,
            samples=sorted(records, key=lambda r: r["start_ms"]),
            desk_rows={s: stored_desk_effects(lab, s, acks) for s in SITES},
            canary_rows={
                s: lab.sql(s, "SELECT token,site FROM lab_quorum_canary ORDER BY token")
                for s in SITES
            },
            decoy={
                s: lab.sql(
                    s,
                    "SELECT customer,status,cardinality(history) FROM alerts WHERE id=%s",
                    (DECOY,),
                )
                for s in SITES
            },
        )
        data["audit"] = verify(data)
        journal.record(
            "completed",
            arm=lost,
            verdict=data["audit"]["verdict"],
            gates=data["audit"]["gates"],
        )
        return data


def main():
    p = argparse.ArgumentParser(description=__doc__)
    add_lab_options(p)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--journal", type=Path, required=True)
    args = p.parse_args()
    if (
        args.output.exists()
        or args.journal.exists()
        or args.rtt_ms != 50
        or args.desk_timeout != 2
    ):
        p.error("Use fresh output paths, 50 ms RTT and a two-second desk timeout")
    prepare_lab(p, args, need_pgbouncer=False)
    journal = Journal(args.journal)
    report = dict(
        verdict="INCOMPLETE",
        application=APP,
        driver=subprocess.check_output(
            ["git", "-C", ROOT, "rev-parse", "HEAD"], text=True
        ).strip(),
        ttl_seconds=20,
        profiles=[],
    )
    try:
        with TemporaryDirectory(prefix="fp-qs-") as root:
            for s in ("b", "a"):
                report["profiles"].append(arm(Path(root) / s, args, s, journal))
                args.output.write_text(json.dumps(report, separators=(",", ":")) + "\n")
        report["verdict"] = (
            "PASS"
            if all(p["audit"]["verdict"] == "PASS" for p in report["profiles"])
            else "FAIL"
        )
    finally:
        args.output.write_text(json.dumps(report, separators=(",", ":")) + "\n")
        journal.close()
    return 0 if report["verdict"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
