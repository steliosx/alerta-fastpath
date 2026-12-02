"""Exercise the HTTP benchmark's verdicts without network or server dependencies."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from bench import duplicate_ingest as bench


class MemoryAPI:
    def __init__(self):
        self.rows = {}
        self.lock = Lock()

    def __call__(self, method, path, body=None):
        with self.lock:
            if method == "POST":
                payload = json.loads(body)
                row = self.rows.get(payload["id"])
                if row is None:
                    row = next((r for r in self.rows.values() if r["resource"] == payload["resource"]), None)
                if row is None:
                    row = dict(payload, duplicateCount=0, repeat=False)
                    self.rows[row["id"]] = row
                else:
                    row.update(duplicateCount=row["duplicateCount"] + 1, repeat=True)
                row["lastReceiveId"] = payload["id"]
                return 201, {"status": "ok", "id": row["id"], "alert": dict(row)}
            if path.startswith("/alerts?"):
                resource = parse_qs(urlsplit(path).query)["resource"][0]
                rows = [dict(r) for r in self.rows.values() if r["resource"] == resource]
                return 200, {"status": "ok", "total": len(rows), "alerts": rows, "more": False}
            return 200, {"status": "ok", "alert": dict(self.rows[path.split("/")[-1]])}


class BenchTest(unittest.TestCase):
    args = ["--disposable", "--key-file", "unused", "--stock-port", "8101", "--tuned-port", "8102", "--candidate-port", "8103"]

    def test_concurrent_clients_report_only_verified_measured_requests(self):
        fixtures = [bench.make_fixture(2, 1) for _ in range(8)]
        result = bench.run_target(MemoryAPI(), fixtures, 1)
        self.assertTrue(result["passed"])
        self.assertEqual(result["persisted_rows"], 8)
        self.assertEqual(result["persisted_duplicates"], 24)
        self.assertEqual(result["planned_measured"], result["attempted_measured"])
        self.assertEqual(result["accepted_measured"], 16)
        self.assertEqual(result["errors"], 0)
        self.assertEqual(result["http_statuses"], {"200": 24, "201": 32})
        self.assertGreater(result["metrics"]["requests_per_second"], 0)

    def test_shared_database_is_detected_before_seed(self):
        fixture = [bench.make_fixture(1, 0)]
        api = MemoryAPI()
        self.assertTrue(bench.run_target(api, fixture, 0)["passed"])
        result = bench.run_target(api, fixture, 0)
        self.assertEqual(result["phase"], "prepare")
        self.assertEqual(result["error_counts"], {"unexpected_persisted_rows": 1})
        self.assertEqual(result["http_statuses"], {"200": 1})
        self.assertEqual(result["attempted_measured"], 0)

    def test_http_acceptance_and_id_count_checks_suppress_timings(self):
        for fault, expected in [
            ("blackout", "http_status"), ("error_envelope", "api_status"), ("another_id", "wrong_response_id"),
            ("stale_last_id", "wrong_id"), ("bool_count", "wrong_duplicate_count"), ("repeat", "wrong_repeat"),
        ]:
            with self.subTest(fault=fault):
                api = MemoryAPI()

                def corrupt(method, path, body=None):
                    status, data = api(method, path, body)
                    if method == "POST" and data["alert"]["repeat"]:
                        if fault == "blackout":
                            return 202, {"status": "ok"}
                        if fault == "error_envelope":
                            data["status"] = "error"
                        if fault == "another_id":
                            data["id"] = "unexpected"
                        if fault == "stale_last_id":
                            data["alert"]["lastReceiveId"] = data["id"]
                        if fault == "bool_count":
                            data["alert"]["duplicateCount"] = True
                        if fault == "repeat":
                            data["alert"]["repeat"] = False
                    return status, data

                result = bench.run_target(corrupt, [bench.make_fixture(3, 0)], 0)
                self.assertEqual(result["phase"], "measured")
                self.assertEqual(result["attempted_measured"], 1)
                self.assertEqual(result["accepted_measured"], 0)
                self.assertEqual(result["error_counts"], {expected: 1})
                self.assertIsNone(result["metrics"])

    def test_readback_requires_unique_row_and_persisted_id_and_count(self):
        for fault in ("extra_row", "list_stale_count", "id_stale_count"):
            with self.subTest(fault=fault):
                api = MemoryAPI()

                def corrupt(method, path, body=None):
                    status, data = api(method, path, body)
                    if data.get("alerts"):
                        if fault == "extra_row":
                            data["total"] = 2
                        if fault == "list_stale_count":
                            data["alerts"][0]["duplicateCount"] = 0
                    if method == "GET" and path.startswith("/alert/") and fault == "id_stale_count":
                        data["alert"]["duplicateCount"] = 0
                    return status, data

                result = bench.run_target(corrupt, [bench.make_fixture(3, 0)], 0)
                self.assertEqual(result["phase"], "readback")
                self.assertEqual(result["accepted_measured"], 3)
                self.assertFalse(result["passed"])
                self.assertIsNone(result["metrics"])

    def test_no_network_before_opt_in_and_argument_bounds(self):
        invalid = [self.args[1:], self.args + ["--tuned-port", "8101"], self.args + ["--clients", "9"],
                   self.args + ["--api-prefix", "https://invalid"], self.args + ["--seconds", "0"],
                   self.args + ["--warmup", "26"], self.args + ["--duplicates", "501"],
                   self.args + ["--clients", "8", "--duplicates", "3"]]
        for argv in invalid:
            with self.subTest(argv=argv), redirect_stderr(io.StringIO()), patch.object(bench, "run_bounded") as run:
                with self.assertRaises(SystemExit):
                    bench.main(argv)
                run.assert_not_called()

    def test_comparison_replays_identical_bytes_with_new_resources_each_time(self):
        port_order = []
        replays = []

        def fake(port, prefix, key, fixtures, warmup, seconds):
            port_order.append(port)
            replays.append([f[2] for f in fixtures])
            return bench.run_target(MemoryAPI(), fixtures, warmup)

        with patch.object(bench, "read_key", return_value="fixture"), \
                patch.object(bench, "run_bounded", side_effect=fake), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(bench.main(self.args + ["--first", "tuned", "--clients", "2", "--duplicates", "3"]), 0)
        self.assertEqual(port_order, [8102, 8103, 8101])
        self.assertEqual(replays[0], replays[1])
        self.assertEqual(replays[0], replays[2])
        self.assertNotEqual(replays[0][0][0], replays[0][1][0])
        self.assertNotIn("fastpath-bench-", output.getvalue())
        self.assertTrue(json.loads(output.getvalue())["comparison_passed"])
        self.assertNotEqual(bench.make_fixture(1, 0)[0]["resource"], bench.make_fixture(1, 0)[0]["resource"])

    def test_incomplete_comparison_returns_nonzero(self):
        verdicts = [{"passed": True}, {"passed": False}, {"passed": True}]
        with patch.object(bench, "read_key", return_value="fixture"), \
                patch.object(bench, "run_bounded", side_effect=verdicts), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(bench.main(self.args), 1)
        self.assertFalse(json.loads(output.getvalue())["comparison_passed"])

    def test_reject_redirect_without_following_or_reading_response_body(self):
        with patch.object(bench, "HTTPConnection") as connection:
            conn = connection.return_value
            response = conn.getresponse.return_value
            response.status = 302
            self.assertEqual(bench.transport(8102, "/api", "fixture")("GET", "/alerts"), (302, None))
            connection.assert_called_once_with("127.0.0.1", 8102, timeout=bench.SOCKET_TIMEOUT)
            self.assertEqual(conn.request.call_args.args, ("GET", "/api/alerts"))
            response.read.assert_not_called()
            conn.close.assert_called_once()

    def test_response_errors_are_bounded_and_scrubbed(self):
        for raw, expected in ((b"private response text", "invalid_json"),
                              (b"x" * (bench.BODY_LIMIT + 1), "response_too_large")):
            with self.subTest(expected=expected), patch.object(bench, "HTTPConnection") as connection:
                response = connection.return_value.getresponse.return_value
                response.status = 200
                response.read.return_value = raw
                with self.assertRaises(bench.Failure) as caught:
                    bench.transport(8102, "", "fixture")("GET", "/alerts")
                self.assertEqual(str(caught.exception), expected)
                response.read.assert_called_once_with(bench.BODY_LIMIT + 1)

    def test_key_file_has_explicit_format_and_owner_only_access(self):
        with TemporaryDirectory() as directory:
            keyfile = Path(directory, "local.key")
            keyfile.write_text("A" * 40 + "\n")
            keyfile.chmod(0o600)
            self.assertEqual(bench.read_key(keyfile), "A" * 40)
            alias = Path(directory, "alias.key")
            alias.symlink_to(keyfile)
            with self.assertRaises(bench.Failure):
                bench.read_key(alias)
            keyfile.chmod(0o644)
            with self.assertRaises(bench.Failure):
                bench.read_key(keyfile)
            keyfile.chmod(0o600)
            keyfile.write_text("untrusted body\nAuthorization: extra")
            with self.assertRaises(bench.Failure) as caught:
                bench.read_key(keyfile)
            self.assertNotIn("untrusted", str(caught.exception))

    def test_wall_limit_stops_worker_and_reports_unknown_partial_counts(self):
        context = Mock()
        reader = Mock()
        sender = Mock()
        context.Pipe.return_value = reader, sender
        reader.poll.return_value = False
        child = context.Process.return_value
        child.is_alive.return_value = True
        with patch.object(bench.multiprocessing, "get_context", return_value=context):
            result = bench.run_bounded(8101, "", "fixture", [bench.make_fixture(3, 0)], 0, 5)
        self.assertFalse(result["passed"])
        self.assertIsNone(result["attempted_measured"])
        self.assertIsNone(result["persisted_rows"])
        self.assertEqual(result["error_counts"], {"wall_time_limit": 1})
        reader.poll.assert_called_once_with(5)
        child.kill.assert_called_once()
        child.join.assert_called_once()

    def test_percentiles_use_nearest_rank(self):
        result = bench.metrics([i / 1000 for i in range(1, 101)], 2)
        self.assertEqual(result["latency_ms"], {"p50": 50, "p95": 95, "p99": 99, "max": 100})
        self.assertEqual(result["requests_per_second"], 50)
