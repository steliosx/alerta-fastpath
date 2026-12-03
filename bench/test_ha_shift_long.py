import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from audit_ha_shift_long import audit
from ha_sender_burst import worker_matches
from ha_shift_long import export_app, main, paced, phase_of, summarize
from ha_topology import Topology


class FakeStop:
    def __init__(self):
        self.now = 0

    def is_set(self):
        return False

    def wait(self, seconds):
        self.now += seconds
        return False


class LongShiftTests(unittest.TestCase):
    def test_cleanup_failure_preserves_previously_flushed_workload(self):
        with tempfile.TemporaryDirectory() as tmp:
            journal = Path(tmp) / "journal"
            summary = Path(tmp) / "summary"

            def completed_then_failed(_, args, _journal):
                args.summary.write_text(json.dumps({"verdict": "PASS", "gates": {"rows": True}}))
                raise RuntimeError("owned fixture teardown")

            argv = [
                "ha_shift_long.py", "--seconds", "150", "--rtt-ms", "50", "--disposable-local",
                "--journal", str(journal), "--summary", str(summary)
            ]
            with patch.object(sys, "argv", argv), patch("ha_shift_long.prepare_lab"), patch(
                "ha_shift_long.run", side_effect=completed_then_failed
            ):
                with self.assertRaisesRegex(RuntimeError, "owned fixture teardown"):
                    main()
            saved = json.loads(summary.read_text())
            self.assertEqual(saved["cleanup_status"], "FAILED")
            self.assertEqual(saved["verdict"], "INCOMPLETE")
            self.assertEqual(saved["workload_verdict"], "PASS")
            self.assertEqual(saved["gates"], {"rows": True})
            events = [json.loads(line)["kind"] for line in journal.read_text().splitlines()]
            self.assertEqual(events, ["initializing", "incomplete"])

    def test_crossing_either_cut_is_not_counted_as_a_steady_request(self):
        cuts = [dict(requested_ms=100, settled_ms=120), dict(requested_ms=200, settled_ms=230)]
        for start, end, expected in [
            (0, 99, "A1"),
            (95, 101, "A-to-B"),
            (115, 125, "A-to-B"),
            (121, 198, "B"),
            (199, 205, "B-to-A"),
            (231, 240, "A2"),
        ]:
            self.assertEqual(phase_of(start, end, cuts), expected)

    def test_rate_clock_never_replays_missed_slots(self):
        stop = FakeStop()
        opportunities = []

        def slow(i):
            opportunities.append(i)
            stop.now += 2.5

        with patch("ha_shift_long.time.monotonic", side_effect=lambda: stop.now):
            result = paced(0, 10, 1, 0, stop, slow)
        self.assertEqual(opportunities, [0, 3, 6, 9])
        self.assertEqual(result, dict(scheduled=10, completed=4, skipped=6, unstarted=0))

    def test_only_measured_successful_results_contribute_to_quantiles(self):
        rows = [dict(ms=i, status=200, ok=True) for i in range(1, 21)]
        rows.append(dict(ms=10000, status=503, ok=False))
        stats = summarize(rows)
        self.assertEqual((stats["ok"], stats["p95_ok_ms"], stats["errors"]), (20, 19, 1))
        self.assertIsNone(summarize(rows[:15])["p95_ok_ms"])

    def test_offline_audit_rechecks_both_actual_member_rows(self):
        head = dict(verdict="PASS", switches=[], configured_seconds=150, active_seconds=150.1)
        events = [
            dict(kind="workload_start", utc="2026-12-03T00:00:00+00:00"),
            dict(kind="finished", utc="2026-12-03T00:02:31+00:00"),
            dict(kind="progress", elapsed_ms=150000),
            dict(kind="desk_receipt", id="a", accepted=True),
            dict(
                kind="sender_receipt",
                state="accepted",
                alert_id="provider-alert",
                server_receipt="r1",
                receipt=dict(provider_id="p", tenant="east", resource="synthetic", source_sent_utc="sent"),
            ),
        ]
        for site in ("a", "b"):
            events.extend(
                [
                    dict(
                        kind="replayed_rows",
                        site=site,
                        lane="sender_receipts",
                        offset=0,
                        rows=[["provider-alert", "east", "synthetic", "p", "sent", 0, "r1", 1]],
                    ),
                    dict(
                        kind="replayed_rows",
                        site=site,
                        lane="desk_acks",
                        offset=0,
                        rows=[["a", "west", "ack", 1, 2]],
                    ),
                ]
            )
        self.assertEqual(audit(head, events)["verdict"], "PASS")
        events[-1]["rows"][0][3] = 2
        self.assertIn("members differ in desk_acks", audit(head, events)["mismatches"])

    def test_long_run_keeps_writer_identity_and_credentials_through_both_promotions(self):
        self.assertTrue(worker_matches("b-app2", True, "sender", ("a", "b")))
        self.assertFalse(worker_matches("b-app1", True, "sender", ("a", "b")))
        self.assertFalse(worker_matches("b-app2", True, "sender"))
        with self.assertRaises(ValueError):
            Topology(Path("/unlikely"), SimpleNamespace(), key_duration=14500)
        with tempfile.TemporaryDirectory() as tmp:
            root = export_app(Path(tmp))
            self.assertTrue((root / "alerta/fastpath.py").is_file())
            self.assertIn("ordered_page=True", (root / "alerta/views/queue.py").read_text())


if __name__ == "__main__":
    unittest.main()
