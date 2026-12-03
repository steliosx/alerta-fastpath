"""Replay the public three-hour evidence and fail closed on corrupted or missing evidence."""

import copy
import gzip
import json
from pathlib import Path
import unittest

from recover_ha_shift_journal import recover


class RecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        results = Path(__file__).parent / "results"
        cls.wrapper = json.loads((results / "2026-12-03-three-hour-ha.json").read_text())
        with gzip.open(results / "2026-12-03-three-hour-ha.jsonl.gz", "rt") as stream:
            cls.journal = [json.loads(line) for line in stream]

    def test_workload_replay_preserves_original_failed_exit(self):
        result = recover(self.wrapper, self.journal)
        self.assertEqual(result["workload_verdict"], "PASS")
        self.assertEqual(result["original_wrapper_verdict"], "INCOMPLETE")
        self.assertEqual(result["outer_cleanup"], "FAILED")
        self.assertEqual(result["audited_rows"]["accepted_desk_acks"], 730)

    def test_missing_finished_record_cannot_be_recovered(self):
        partial = [r for r in self.journal if r["kind"] != "finished"]
        with self.assertRaises(ValueError):
            recover(self.wrapper, partial)

    def test_changed_physical_row_fails_despite_original_pass_marker(self):
        altered = copy.deepcopy(self.journal)
        block = next(r for r in altered if r["kind"] == "replayed_rows" and r["lane"] == "desk_acks")
        block["rows"][0][2] = "closed"
        result = recover(self.wrapper, altered)
        self.assertEqual(result["workload_verdict"], "FAIL")
        self.assertTrue(result["audited_rows"]["mismatches"])

    def test_dropped_scheduled_request_fails_final_count_gate(self):
        altered = list(self.journal)
        altered.pop(next(i for i, r in enumerate(altered) if r["kind"] == "request"))
        result = recover(self.wrapper, altered)
        self.assertFalse(result["final_checkpoint_counts_confirmed"])
        self.assertEqual(result["workload_verdict"], "FAIL")
