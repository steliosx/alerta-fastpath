"""SQL index treatments for the private, seeded cluster in pool_matrix.py."""

from datetime import datetime
from hashlib import md5
import json
from pathlib import Path
import subprocess
import sys
from uuid import UUID


TRIAL_DB = "fastpath_read_index_trial"
ROOT = Path(__file__).resolve().parents[1]
RECENT_INDEX = "CREATE INDEX trial_recent ON alerts (last_receive_time DESC) INCLUDE (severity, status)"
TRIGRAM_INDEX = "CREATE INDEX trial_severity_trgm ON alerts USING gin (severity gin_trgm_ops)"
CUTOFF = datetime(2026, 1, 1)  # Later than the last row on both supported fixture sizes.
EXPLAIN = "EXPLAIN (ANALYZE, BUFFERS, WAL, TIMING OFF, FORMAT JSON) "


def compiled_reads(source_root=ROOT):
    """Import the selected source in isolation from modules already loaded by the matrix."""
    result = subprocess.run(
        [sys.executable, "-I", "-B", str(Path(__file__).resolve()), str(Path(source_root).resolve())],
        check=True, capture_output=True, text=True, timeout=20,
    )
    return json.loads(result.stdout)


def _capture_reads(source_root):
    from psycopg2.extensions import adapt
    from werkzeug.datastructures import MultiDict

    sys.path.insert(0, str(source_root))
    import alerta
    from alerta.database.backends.postgres import Alerts, Backend
    if Path(alerta.__file__).resolve().parent != source_root / "alerta":
        raise RuntimeError("Index trial imported another checkout or installed version of Alerta")

    class Capture(Backend):
        def _select_rows(self, query, bindings, fetch_size=None):
            # The matrix SQL callback accepts SQL text. Render these fixed ASCII
            # fixture parameters with the same psycopg adapters as the server.
            values = {}
            for key, value in bindings.items():
                adapter = self._adapt_datetime(value) if isinstance(value, datetime) else adapt(value)
                values[key] = adapter.getquoted().decode("ascii")
            self.statement = query % values
            return []

    capture = Capture()
    count = Alerts.from_params(MultiDict())
    capture.get_severity_status_counts(count)
    statements = {"count": capture.statement}
    params = MultiDict({"page-size": "10", "sort-by": "lastReceiveTime"})
    for name in ("list", "search"):
        if name == "search":
            params["q"] = "event:Capacity AND environment:Production AND severity:critical"
        query = Alerts.from_params(params, query_time=CUTOFF)
        capture.get_severity_status_counts(query)
        statements[name + "_counts"] = capture.statement
        capture.get_alerts(query, page=1, page_size=10)
        statements[name + "_page"] = capture.statement
    return statements


def seed_id(i):
    return str(UUID(md5(f"pool-{i}".encode(), usedforsecurity=False).hexdigest()))


def checked_result(name, output, rows):
    if name.endswith("_page"):
        ids = [line.split("|", 1)[0] for line in output.splitlines()]
        step = 100 if name == "search_page" else 1
        first = rows - rows % step
        expected = [seed_id(i) for i in range(first, first - 10 * step, -step)]
        if ids != expected:
            raise RuntimeError(f"{name} returned incorrect page membership or ordering")
        return {"ids": ids}

    severity, status = {}, {}
    for line in output.splitlines():
        sev, state, by_severity, count = line.split("|")
        if by_severity == "1":
            severity[sev] = int(count)
        elif by_severity == "0":
            status[state] = int(count)
        else:
            raise RuntimeError(f"{name} returned an unknown grouping")
    matches = rows // 100
    expected_severity = {"critical": matches}
    if name != "search_counts":
        expected_severity["normal"] = rows - matches
    if severity != expected_severity or status != {"open": sum(expected_severity.values())}:
        raise RuntimeError(f"{name} returned incorrect severity or status counts")
    return {"severity": severity, "status": status}


def write_proxy(sql, rows):
    # Update separate rows in one statement. This isolates the index maintenance
    # relevant to duplicates, outside the timed HTTP paths and read measurements.
    touched = 256
    ids = ",".join(f"'{seed_id(i * rows // touched)}'" for i in range(1, touched + 1))
    statement = f"""
        UPDATE alerts SET duplicate_count = duplicate_count + 1,
                          last_receive_time = last_receive_time + interval '1 second'
        WHERE id IN ({ids})
    """
    # Match the full-page-image boundary across disposable clones.
    sql(TRIAL_DB, "CHECKPOINT")
    plan = json.loads(sql(TRIAL_DB, EXPLAIN + statement))[0]
    actual = sql(TRIAL_DB, f"""
        SELECT count(*) FILTER (WHERE id IN ({ids}) AND duplicate_count = 1
                                AND last_receive_time = create_time + interval '1 second'),
               sum(duplicate_count) FROM alerts
    """)
    if actual != f"{touched}|{touched}":
        raise RuntimeError("Duplicate-update proxy failed its persisted row check")
    return {"updated_rows": touched, "plan": plan}


def run_read_index_trial(cmd, sql, *, rows, source_root=ROOT):
    """Use matrix's lab-local cmd/sql callbacks after HTTP trials, before cluster shutdown."""
    if rows not in (1000, 100000):
        raise ValueError("Expected a supported pool-matrix seed size")
    statements = compiled_reads(source_root)
    baseline = None
    arms = []
    treatments = [
        ("seed_indexes", False, False),
        ("recent", True, False),
        ("trigram", False, True),
        ("recent_and_trigram", True, True),
    ]
    for treatment, recent, trigram in treatments:
        # An existing database causes createdb to fail before entering the cleanup block.
        cmd("createdb", "-T", "seed", TRIAL_DB)
        try:
            if recent:
                sql(TRIAL_DB, RECENT_INDEX)
            if trigram:
                sql(TRIAL_DB, "CREATE EXTENSION pg_trgm")
                sql(TRIAL_DB, TRIGRAM_INDEX)
            indexes = json.loads(sql(TRIAL_DB, """
                SELECT jsonb_object_agg(indexrelid::regclass::text, pg_relation_size(indexrelid))
                  FROM pg_index WHERE indrelid = 'alerts'::regclass
            """))
            results, plans = {}, {}
            for name, statement in statements.items():
                results[name] = checked_result(name, sql(TRIAL_DB, statement), rows)
                plans[name] = [json.loads(sql(TRIAL_DB, EXPLAIN + statement))[0] for _ in range(3)]
            if baseline is None:
                baseline = results
            elif baseline != results:
                raise RuntimeError(f"Index treatment {treatment} changed query results")
            arms.append({
                "treatment": treatment, "index_sizes_bytes": indexes, "readback": results,
                "read_plans": plans, "duplicate_update_proxy": write_proxy(sql, rows),
            })
        finally:
            cmd("dropdb", TRIAL_DB)
    return {
        "rows": rows, "list_cutoff_utc": CUTOFF.isoformat() + "Z", "statements": statements,
        "method": "Sequential psql calls, each in a fresh session. One correctness read warms each "
                  "statement, followed by three server-side EXPLAIN ANALYZE samples. Each clone inherits "
                  "the same VACUUM ANALYZE seed. Timings exclude client connection setup and HTTP.",
        "write_method": "One committed 256-row UPDATE after CHECKPOINT changes last_receive_time and "
                        "duplicate_count on distinct alerts. EXPLAIN WAL measures executor WAL including "
                        "full-page images and excludes the commit record. This is an index-maintenance proxy.",
        "arms": arms,
    }


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Pass an Alerta source checkout or exported archive to print the read SQL.")
    print(json.dumps(_capture_reads(Path(sys.argv[1]).resolve())))
