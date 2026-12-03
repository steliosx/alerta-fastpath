from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch
from ha_witness_quorum import counts, dcs, VoterLab


class VoterTest(TestCase):
    def test_only_stored_disposable_process_is_terminated(self):
        t = object.__new__(VoterLab)
        other, victim = Mock(), Mock()
        victim.poll.return_value = None
        t.procs = [other, victim]
        t.active_voters = {"b": victim}
        t.interrupt_voter("b")
        victim.terminate.assert_called_once()
        other.terminate.assert_not_called()
        self.assertEqual(t.procs, [other])
        self.assertEqual(t.active_voters, {"b": None})

    def test_restore_refuses_missing_original_wal(self):
        t = object.__new__(VoterLab)
        t.root = Path("/missing-test")
        t.active_voters = {"c": None}
        t.voter_args = {"c": ["etcd", "--data-dir", "/missing-test/etcd-c"]}
        with self.assertRaises(RuntimeError):
            t.restore_voter(None, "c")

    def test_acknowledged_dcs_range_requires_a_linearizable_response(self):
        with patch(
            "ha_witness_quorum.http", return_value=(200, {"error": "no leader"}, None)
        ) as request:
            self.assertFalse(dcs(Mock(ports={("a", "dcs"): 5}), "a")["ok"])
            self.assertFalse(request.call_args.args[3]["serializable"])

    def test_phase_excludes_boundary_spanning_canary(self):
        rows = [
            dict(kind="direct", site="b", committed=True, start_ms=0, end_ms=2),
            dict(kind="direct", site="b", committed=False, start_ms=2, end_ms=3),
        ]
        self.assertEqual(
            counts(rows, 1, 4)["direct"]["b"],
            {"n": 1, "ok": 0, "first_ms": None, "last_ms": None},
        )
