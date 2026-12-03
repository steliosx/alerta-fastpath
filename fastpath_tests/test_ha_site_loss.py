"""Source-only unplanned site-loss trial checks. No sockets, daemons or databases are started."""

from contextlib import ExitStack
import importlib
from pathlib import Path
import select
import signal
import sys
import unittest
from unittest.mock import MagicMock, Mock, patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "bench"), *sys.path]):
    trial = importlib.import_module("ha_site_loss")


class SiteLossTest(unittest.TestCase):
    def test_cut_requires_stopped_sender_stationary_replica_flush_and_local_wal_growth(self):
        cut = dict(senders_to_b=0, writer_flush="0/FFFFF010", replica_receive_flushed="0/FFFFF000")
        last = dict(cut, writer_flush="1/10")
        self.assertEqual(trial.gap_bytes(cut, last), 4112)
        for invalid in (dict(last, senders_to_b=1), dict(last, replica_receive_flushed="1/10"), cut):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                trial.gap_bytes(cut, invalid)

    def test_distinguishes_missing_response_http_failure_and_success_with_failed_readback(self):
        known = trial.Attempt("x", "a", 1, put_status=200, accepted=True)
        unknown = trial.Attempt("y", "b", 2)
        refused = trial.Attempt("z", "a", 3, put_status=503)
        lab = Mock()
        lab.sql.return_value = [("x", "west", "open", 0, 1), ("y", "west", "ack", 1, 2),
                                ("z", "west", "open", 0, 1)]
        result = trial.receipts(lab, "b", [known, unknown, refused])
        self.assertEqual(result["accepted_lost_ids"], ["x"])
        self.assertEqual(result["returned_200_ok_ids"], ["x"])
        self.assertEqual(result["ambiguous_no_put_response_ids"], ["y"])
        self.assertEqual(result["uncertain_applied_ids"], ["y"])
        self.assertEqual(result["non_success_put_response_ids"], ["z"])
        with self.assertRaises(RuntimeError):
            trial.receipts(lab, "a", [known, known])

    def test_missing_rows_cannot_masquerade_as_accepted_loss(self):
        lab = Mock()
        lab.sql.return_value = []
        with self.assertRaises(RuntimeError):
            trial.receipts(lab, "b", [trial.Attempt("missing", "a", 0, put_status=200, accepted=True)])

    def test_postmaster_exit_must_precede_observation_of_b_still_in_recovery(self):
        lab = Mock()
        lab.ports = {("a", name): index for index, name in enumerate(("pg", "rest", "dcs"))}
        lab.sql.return_value = [(False,)]
        watcher = Mock()
        watcher.poll.side_effect = [[], [(404, select.POLLIN)]]
        with patch.object(trial.select, "poll", return_value=watcher), patch.object(trial, "closed_port", return_value=True), \
             patch.object(trial.signal, "pidfd_send_signal") as send, self.assertRaisesRegex(RuntimeError, "in recovery"):
            trial.fence(lab, 404, 0)
        send.assert_called_once_with(404, signal.SIGQUIT)
        self.assertEqual([x.args[0] for x in lab.crash.call_args_list], ["patroni-a", "etcd-a"])

    def test_patroni_lease_can_precede_pg_timeline_readiness(self):
        lab = Mock()
        lab.sql.side_effect = [[(None,)], [("00000001",)], [("00000002",)]]
        self.assertFalse(trial.promoted_timeline(lab, "00000001"))
        self.assertFalse(trial.promoted_timeline(lab, "00000001"))
        self.assertEqual(trial.promoted_timeline(lab, "00000001"), "00000002")
        self.assertIn("CASE WHEN NOT pg_is_in_recovery()", lab.sql.call_args.args[1])

    def test_recovery_time_uses_correct_app_and_finished_readback(self):
        old = trial.Attempt("old", "a", 10, put_app="a-app1", get_app="b-app1", confirmed=True, total_ms=4)
        good = trial.Attempt("new", "a", 50, put_app="b-app2", get_app="b-app1", confirmed=True, total_ms=7.5)
        self.assertEqual(trial.recovery_time([old, good]), 57.5)
        with self.assertRaises(RuntimeError):
            trial.recovery_time([old])

    def test_wal_cut_closes_only_that_dedicated_relay_even_on_subsequent_teardown(self):
        lab = object.__new__(trial.LossTopology)
        lab.wal_stacks = {}
        relay_a, relay_b = MagicMock(), MagicMock()
        def upstream(_lab, stack, site):
            return stack.enter_context({"a": relay_a, "b": relay_b}[site])
        with patch.object(trial.Topology, "wal_relay", upstream), ExitStack() as stack:
            lab.wal_relay(stack, "a")
            lab.wal_relay(stack, "b")
            lab.wal_stacks["a"].close()
            relay_a.__exit__.assert_called_once()
            relay_b.__exit__.assert_not_called()
        relay_a.__exit__.assert_called_once()
        relay_b.__exit__.assert_called_once()

    def test_survivors_verify_distinct_voters_same_cluster_using_linearizable_reads(self):
        lab = Mock(scope="owned")
        lab.ports = {("b", "dcs"): 1, ("c", "dcs"): 2}
        def reply(member, cluster, value):
            return (200, {"header": dict(member_id=member, cluster_id=cluster, revision="4"),
                          "kvs": [{"value": value}]}, None)
        b = reply("b", "cluster", "Yg==")
        for c, valid in [(reply("c", "cluster", "Yg=="), True), (b, False),
                         (reply("c", "other", "Yg=="), False), (reply("c", "cluster", "YQ=="), False)]:
            with self.subTest(c=c), patch.object(trial, "http", side_effect=[b, c]) as request:
                self.assertEqual(bool(trial.dcs_witness(lab)), valid)
                self.assertIs(request.call_args.args[-1]["serializable"], False)
