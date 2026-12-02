"""Compare three disposable, loopback Alerta APIs with bounded synchronous clients."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.client import HTTPConnection, HTTPException
import json
import math
import multiprocessing
import os
import re
import stat
import sys
from time import perf_counter
from urllib.parse import urlencode
from uuid import uuid4


VARIANTS = ("stock", "tuned", "candidate")
BODY_LIMIT = 1024 * 1024
SOCKET_TIMEOUT = 5


class Failure(Exception):
    """A benchmark-generated error code safe to include in a report."""


def read_key(path):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o077):
                raise Failure("use an owner-only regular key file")
            raw = stream.read(128)
    except OSError:
        raise Failure("could not open the disposable key file") from None
    if not re.fullmatch(rb"[A-Za-z0-9_-]{40}\n?", raw):
        raise Failure("expected one generated 40-character Alerta key")
    return raw.rstrip(b"\n").decode("ascii")


def transport(port, prefix, key):
    headers = {"Content-Type": "application/json", "Accept": "application/json", "Authorization": "Key " + key}

    def request(method, path, payload=None):
        # http.client connects directly and never follows redirects or uses .netrc.
        conn = HTTPConnection("127.0.0.1", port, timeout=SOCKET_TIMEOUT)
        try:
            conn.request(method, prefix + path, body=payload, headers=headers)
            response = conn.getresponse()
            status = response.status
            if status != (201 if method == "POST" else 200):
                return status, None
            raw = response.read(BODY_LIMIT + 1)
            if len(raw) > BODY_LIMIT:
                raise Failure("response_too_large")
            try:
                return status, json.loads(raw)
            except (ValueError, RecursionError):
                raise Failure("invalid_json") from None
        except (OSError, HTTPException):
            raise Failure("transport_error") from None
        finally:
            conn.close()

    return request


def make_fixture(duplicates, warmup):
    # Generate once per invocation. Every variant receives the same request bytes.
    resource = f"fastpath-bench-{uuid4().hex}"
    common = {"resource": resource, "event": "SyntheticDuplicate", "environment": "Development",
              "severity": "major", "service": ["Benchmark"], "origin": "fastpath-bench",
              "text": "Synthetic duplicate ingest"}
    ids = [str(uuid4()) for _ in range(1 + warmup + duplicates)]
    bodies = [json.dumps(dict(common, id=receive_id)).encode("utf-8") for receive_id in ids]
    return common, ids, bodies


def checked_response(request, method, path, statuses, payload=None):
    status, data = request(method, path, payload)
    statuses[str(status)] += 1
    if status != (201 if method == "POST" else 200):
        raise Failure("http_status")
    if not isinstance(data, dict) or data.get("status") != "ok":
        raise Failure("api_status")
    return data


def check_alert(alert, fixture, index):
    common, ids, _ = fixture
    if not isinstance(alert, dict):
        raise Failure("missing_alert")
    for field in ("resource", "event", "environment", "severity", "text"):
        if alert.get(field) != common[field]:
            raise Failure("wrong_" + field)
    if alert.get("id") != ids[0] or alert.get("lastReceiveId") != ids[index]:
        raise Failure("wrong_id")
    count = alert.get("duplicateCount")
    if type(count) is not int or count != index:
        raise Failure("wrong_duplicate_count")
    if alert.get("repeat") is not (index > 0):
        raise Failure("wrong_repeat")


def search(request, path, statuses, expected_rows):
    data = checked_response(request, "GET", path, statuses)
    rows = data.get("alerts")
    if (type(data.get("total")) is not int or data["total"] != expected_rows
            or data.get("more") is not False or not isinstance(rows, list) or len(rows) != expected_rows):
        raise Failure("unexpected_persisted_rows")
    return rows


def metrics(seconds, elapsed):
    ordered = sorted(seconds)

    def percentile(percent):
        return round(ordered[math.ceil(percent * len(ordered) / 100) - 1] * 1000, 3)

    return {"elapsed_seconds": round(elapsed, 6), "requests_per_second": round(len(seconds) / elapsed, 3),
            "latency_ms": {"p50": percentile(50), "p95": percentile(95), "p99": percentile(99),
                           "max": round(ordered[-1] * 1000, 3)}}


@dataclass
class Client:
    fixture: tuple
    statuses: Counter = field(default_factory=Counter)
    samples: list = field(default_factory=list)
    attempts: int = 0
    error: str = ""
    persisted_duplicates: int = 0

    @property
    def path(self):
        return "/alerts?" + urlencode({"resource": self.fixture[0]["resource"], "page-size": 2})

    def post(self, request, index, measured=False):
        _, ids, bodies = self.fixture
        if measured:
            self.attempts += 1
        start = perf_counter()
        data = checked_response(request, "POST", "/alert", self.statuses, bodies[index])
        latency = perf_counter() - start
        if data.get("id") != ids[0]:
            raise Failure("wrong_response_id")
        check_alert(data.get("alert"), self.fixture, index)
        if measured:
            self.samples.append(latency)

    def prepare(self, request, warmup):
        search(request, self.path, self.statuses, expected_rows=0)
        for index in range(warmup + 1):
            self.post(request, index)

    def measure(self, request, warmup):
        for index in range(warmup + 1, len(self.fixture[1])):
            self.post(request, index, measured=True)

    def readback(self, request, warmup):
        ids = self.fixture[1]
        last = len(ids) - 1
        rows = search(request, self.path, self.statuses, expected_rows=1)
        check_alert(rows[0], self.fixture, last)
        detail = checked_response(request, "GET", "/alert/" + ids[0], self.statuses)
        check_alert(detail.get("alert"), self.fixture, last)
        self.persisted_duplicates = last


def run_target(request, fixtures, warmup):
    clients = [Client(fixture) for fixture in fixtures]
    elapsed = 0.0

    def run_phase(client):
        try:
            operation(client, request, warmup)
        except Failure as error:
            client.error = str(error)

    with ThreadPoolExecutor(max_workers=len(clients)) as pool:
        for phase, operation in (("prepare", Client.prepare), ("measured", Client.measure),
                                 ("readback", Client.readback)):
            start = perf_counter()
            list(pool.map(run_phase, clients))
            if phase == "measured":
                elapsed = perf_counter() - start
            if any(client.error for client in clients):
                break
    failures = Counter(client.error for client in clients if client.error)
    samples = [sample for client in clients for sample in client.samples]
    attempts = sum(client.attempts for client in clients)
    failed_posts = attempts - len(samples)
    return {
        "passed": not failures, "phase": phase if failures else "complete",
        "planned_measured": sum(len(fixture[1]) - warmup - 1 for fixture in fixtures),
        "attempted_measured": attempts, "accepted_measured": len(samples), "failed_measured": failed_posts,
        "measured_error_rate": failed_posts / attempts if attempts else None,
        "errors": sum(failures.values()), "error_counts": dict(failures),
        "http_statuses": dict(sum((client.statuses for client in clients), Counter())),
        "persisted_rows": None if failures else len(clients),
        "persisted_duplicates": None if failures else sum(client.persisted_duplicates for client in clients),
        "metrics": None if failures else metrics(samples, elapsed),
    }


def target_process(sender, port, prefix, key, fixtures, warmup):
    try:
        sender.send(run_target(transport(port, prefix, key), fixtures, warmup))
    finally:
        sender.close()


def run_bounded(port, prefix, key, fixtures, warmup, seconds):
    # Terminate the entire HTTP client process on timeout, including blocked workers.
    ctx = multiprocessing.get_context("spawn")
    reader, sender = ctx.Pipe(duplex=False)
    child = ctx.Process(target=target_process, args=(sender, port, prefix, key, fixtures, warmup))
    child.start()
    sender.close()
    error = "wall_time_limit"
    try:
        if reader.poll(seconds):
            try:
                return reader.recv()
            except EOFError:
                error = "worker_exited"
    finally:
        reader.close()
        if child.is_alive():
            child.kill()
        child.join()
        child.close()
    # After a forced stop, the parent cannot establish how many writes committed.
    return {"passed": False, "phase": "interrupted", "errors": 1, "error_counts": {error: 1},
            "planned_measured": sum(len(fixture[1]) - warmup - 1 for fixture in fixtures),
            "attempted_measured": None, "accepted_measured": None, "failed_measured": None,
            "measured_error_rate": None, "http_statuses": None,
            "persisted_rows": None, "persisted_duplicates": None, "metrics": None}


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable", action="store_true", required=True,
                        help="confirm all three services and their databases are disposable and isolated")
    parser.add_argument("--key-file", required=True, help="owner-only file containing the generated disposable API key")
    for name in VARIANTS:
        parser.add_argument(f"--{name}-port", type=int, required=True)
    parser.add_argument("--api-prefix", choices=("/", "/api"), default="/")
    parser.add_argument("--clients", type=int, default=1, help="concurrent clients with independent alert identities (1..8)")
    parser.add_argument("--duplicates", type=int, default=100, help="measured duplicates per variant (1..500)")
    parser.add_argument("--warmup", type=int, default=5, help="unmeasured duplicates per client (0..25)")
    parser.add_argument("--seconds", type=int, default=60, help="wall time limit per variant (1..120)")
    parser.add_argument("--first", choices=VARIANTS, default=VARIANTS[0], help="rotate execution order")
    args = parser.parse_args(argv)
    ports = [getattr(args, f"{name}_port") for name in VARIANTS]
    if len(set(ports)) != len(ports) or any(not 1024 <= port <= 65535 for port in ports):
        parser.error("use three distinct loopback ports between 1024 and 65535")
    if not (1 <= args.clients <= 8 and args.clients <= args.duplicates):
        parser.error("use 1..8 clients with at least one measured duplicate each")
    if not (1 <= args.duplicates <= 500 and 0 <= args.warmup <= 25 and 1 <= args.seconds <= 120):
        parser.error("duplicates, warmup or seconds exceeds its documented bounds")
    return args


def main(argv=None):
    args = parse_args(argv)
    try:
        key = read_key(args.key_file)
    except Failure as error:
        print(str(error), file=sys.stderr)
        return 2
    each, remainder = divmod(args.duplicates, args.clients)
    fixtures = [make_fixture(each + (index < remainder), args.warmup) for index in range(args.clients)]
    start = VARIANTS.index(args.first)
    order = VARIANTS[start:] + VARIANTS[:start]
    results = {}
    for name in order:
        results[name] = run_bounded(getattr(args, f"{name}_port"), args.api_prefix.rstrip("/"), key,
                                    fixtures, args.warmup, args.seconds)
    passed = all(result["passed"] for result in results.values())
    print(json.dumps({"schema": 1, "workload": "independent-resource duplicate ingest", "clients": args.clients, "order": order,
                      "warmup": args.warmup, "duplicates": args.duplicates, "seconds_per_variant": args.seconds,
                      "comparison_passed": passed, "variants": results}, indent=2))
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
