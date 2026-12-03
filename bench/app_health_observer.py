"""Read-only measurements of private HAProxy health, worker GTG completions and PostgreSQL calls."""

from collections import Counter
import csv
import json
from pathlib import Path
import socket
import time

SITES = ("a", "b")
WORKERS = tuple(f"{site}-{role}" for site in SITES for role in ("app1", "app2"))
GROUPS = {"apps_a", "apps_b", "senders_a", "senders_b", "writable"}


def runtime_rows(data):
    lines = data.splitlines()
    if not lines or not lines[0].startswith("# pxname,"):
        raise ValueError("Missing HAProxy stats header")
    lines[0] = lines[0][2:]
    result = {}
    for row in csv.DictReader(lines):
        if row["type"] != "2" or row["pxname"] not in GROUPS:
            continue
        route = f"{row['pxname']}/{row['svname']}"
        result[route] = dict(
            status=row["status"],
            failed=int(row["chkfail"] or 0),
            down=int(row["chkdown"] or 0),
        )
    expected = {
        "apps_a/app1",
        "apps_b/app1",
        "senders_a/app2",
        "senders_b/app2",
        "writable/a",
        "writable/b",
    }
    if set(result) != expected:
        raise ValueError("Unexpected HAProxy route set")
    return result


def settled(states):
    return all(
        record["status"] == ("DOWN" if route == "writable/b" else "UP")
        for by_site in states.values()
        for route, record in by_site.items()
    )


class ProbeCounter:
    def __init__(self, directory):
        self.root = Path(directory)
        self.query_id = None

    def configure(self, name, argv):
        # Only the disposable benchmark processes pass through this hook.
        argv = list(argv)
        if name in WORKERS:
            return [
                *argv,
                "--config",
                str(Path(__file__).with_name("ha_gtg_counter.py")),
            ]
        if name.startswith("haproxy-"):
            conf = Path(argv[argv.index("-f") + 1])
            path = self.root / (name + ".sock")
            if len(str(path).encode()) >= 104:
                raise ValueError("Private socket path too long")
            data = conf.read_text()
            if not data.startswith("global\n"):
                raise ValueError("Unknown private HAProxy configuration")
            conf.write_text(
                data.replace(
                    "global\n",
                    f"global\n    stats socket {path} mode 600 level user\n",
                    1,
                )
            )
        if name.startswith("patroni-"):
            conf = Path(argv[-1])
            data = json.loads(conf.read_text())
            pg = data["bootstrap"]["dcs"]["postgresql"]["parameters"]
            pg.update(
                shared_preload_libraries="pg_stat_statements", compute_query_id="on"
            )
            conf.write_text(json.dumps(data))
        return argv

    def states(self):
        result = {}
        for site in SITES:
            with socket.socket(socket.AF_UNIX) as sock:
                sock.settimeout(2)
                sock.connect(str(self.root / f"haproxy-{site}.sock"))
                sock.sendall(b"show stat\n")
                sock.shutdown(socket.SHUT_WR)
                chunks = []
                while data := sock.recv(65536):
                    chunks.append(data)
                    if len(chunks) > 128:
                        raise ValueError("Unexpected stats size")
            result[site] = runtime_rows(b"".join(chunks).decode("utf-8"))
        return result

    def prepare(self, lab):
        lab.sql("a", "CREATE EXTENSION pg_stat_statements")
        # Identify this typed boolean statement independently via the observer role. Other constant
        # queries normalize to SELECT $1, but differing SQL types can have different query IDs.
        lab.sql("a", "SELECT pg_stat_statements_reset()")
        lab.sql("a", "SELECT true")
        rows = lab.sql(
            "a",
            """SELECT queryid FROM pg_stat_statements
            WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
            AND userid = current_user::regrole AND query IN ('SELECT $1','SELECT true')""",
        )
        if len(rows) != 1:
            raise RuntimeError(
                "Cannot identify exact typed database readiness statement"
            )
        self.query_id = rows[0][0]

    def trace(self, zero, stop):
        snapshots = []
        previous = None
        while not stop.is_set():
            states = self.states()
            if states != previous:
                snapshots.append(
                    dict(
                        at_ms=round((time.monotonic() - zero) * 1000, 3), states=states
                    )
                )
                previous = states
            stop.wait(0.15)
        return snapshots

    def snapshot(self, lab, zero):
        before = time.monotonic()
        stats = lab.sql(
            "a",
            """SELECT COALESCE(sum(calls) FILTER (WHERE queryid=%s),0)::bigint,
            COALESCE(sum(total_exec_time) FILTER (WHERE queryid=%s),0),
            COALESCE(sum(calls),0)::bigint FROM pg_stat_statements
            WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND userid='fp_app'::regrole""",
            (self.query_id, self.query_id),
        )[0]
        classes = lab.sql(
            "a",
            """SELECT CASE WHEN queryid=%s THEN 'readiness' WHEN upper(query) IN
            ('BEGIN','COMMIT','ROLLBACK','RESET ALL','DISCARD ALL') THEN upper(query)
            WHEN upper(query) LIKE 'SET %%' THEN 'SET' WHEN upper(query) LIKE 'SELECT %%' THEN 'other SELECT'
            ELSE 'other' END AS qclass, sum(calls)::bigint FROM pg_stat_statements
            WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND userid='fp_app'::regrole GROUP BY qclass""",
            (self.query_id,),
        )
        workers = {}
        for app in WORKERS:
            path = self.root / f"{app}.gtg"
            workers[app] = (
                dict(Counter(path.read_text().splitlines())) if path.is_file() else {}
            )
        return dict(
            at_ms=round((before - zero) * 1000, 3),
            sample_ms=round((time.monotonic() - before) * 1000, 3),
            gtg_sql=stats[0],
            gtg_exec_ms=stats[1],
            all_app_sql=stats[2],
            app_sql_classes=dict(classes),
            workers=workers,
            states=self.states(),
        )


def delta(left, right):
    elapsed = (right["at_ms"] - left["at_ms"]) / 1000
    workers = {
        app: right["workers"][app].get("200", 0) - left["workers"][app].get("200", 0)
        for app in WORKERS
    }
    failures = sum(
        sum(v for status, v in right["workers"][app].items() if status != "200")
        - sum(v for status, v in left["workers"][app].items() if status != "200")
        for app in WORKERS
    )
    sql = right["gtg_sql"] - left["gtg_sql"]
    state_changes = {
        f"{site}/{route}": {
            k: row[k] - left["states"][site][route][k] for k in ("failed", "down")
        }
        for site, routes in right["states"].items()
        for route, row in routes.items()
    }
    return dict(
        seconds=round(elapsed, 3),
        gtg_sql=sql,
        sql_per_sec=round(sql / elapsed, 3),
        gtg_exec_ms=round(right["gtg_exec_ms"] - left["gtg_exec_ms"], 4),
        all_app_sql=right["all_app_sql"] - left["all_app_sql"],
        workers_200=workers,
        http_failures=failures,
        proxy_changes=state_changes,
    )
