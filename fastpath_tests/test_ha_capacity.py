"""Offline checks for the disposable HA trial's routing and evidence gates."""

import importlib
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "bench"), *sys.path]):
    trial = importlib.import_module("ha_capacity")
    topology = importlib.import_module("ha_topology")


def confirmed(ident="one", site="a"):
    return trial.Attempt(ident, site, 0.0, put_status=200, accepted=True, confirmed=True,
                         total_ms=5, put_app=site+"-app1", get_app=site+"-app2")


class EvidenceTest(unittest.TestCase):
    def test_role_readiness_recovers_from_temporarily_closed_listener(self):
        from unittest.mock import Mock
        check = Mock(side_effect=[ConnectionRefusedError(), True])
        with patch.object(topology.time, "sleep"):
            self.assertTrue(topology.until(check, "member"))
        self.assertEqual(check.call_count, 2)

    def test_accepted_writes_survive_even_if_readback_failed(self):
        entry = confirmed()
        entry.confirmed = False
        recovered = trial.accounting([entry], [("one", "west", "ack", 1, 2)])
        self.assertEqual((recovered["accepted"], recovered["confirmed"], recovered["accepted_lost_ids"]), (1, 0, []))
        for value in [[], [("one", "west", "open", 0, 1)], [("one", "west", "ack", 2, 3)],
                      [("one", "east", "ack", 1, 2)], [("one", "west", "ack", 0, 2)]]:
            self.assertEqual(trial.accounting([entry], value)["accepted_lost_ids"], ["one"])

    def test_uncertain_writes_are_reconciled_without_retries(self):
        entries = [trial.Attempt(str(i), "b", 1.5, put_status=503) for i in range(3)]
        result = trial.accounting(entries, [("0", "west", "open", 0, 1), ("1", "west", "ack", 1, 2)])
        self.assertEqual(result["uncertain_untouched_ids"], ["0"])
        self.assertEqual(result["uncertain_applied_ids"], ["1"])
        self.assertEqual(result["invalid_ids"], ["2"])

    def test_route_requires_both_put_and_readback_from_new_writer_site(self):
        entry = confirmed(site="b")
        self.assertTrue(trial.routed(entry, "b"))
        entry.get_app = "a-app2"
        self.assertFalse(trial.routed(entry, "b"))

    def test_rtt_and_tail_sample_gates(self):
        healthy = [confirmed(str(i)) for i in range(20)]
        self.assertIn("p95", trial.latency(healthy)["a"]["confirmed_latency_ms"])
        self.assertNotIn("p95", trial.latency(healthy[:19])["a"]["confirmed_latency_ms"])
        self.assertNotIn("p99", trial.latency(healthy)["a"]["confirmed_latency_ms"])
        self.assertEqual(trial.latency(healthy)["b"]["confirmed_latency_ms"], {"n": 0})

    def test_observer_keeps_missing_replay_lag_distinct_from_zero(self):
        data = [{"site": "a", "in_recovery": False, "app_backends": 2, "wal": [
            {"state": "streaming", "behind_bytes": 0, "replay_lag_ms": None}]}]
        result = trial.observer_summary(data, "a")
        self.assertEqual(result["max_observed_replay_gap_bytes"], 0)
        self.assertIsNone(result["max_reported_replay_lag_ms"])
        self.assertIsNone(trial.observer_summary(data, "b")["max_observed_app_backends"])

    def test_remote_writer_sql_health_and_both_workers_cross_wan(self):
        local = {}; remote = {}
        for i, site in enumerate(("a", "b")):
            for j, role in enumerate(("pg", "rest", "app1", "app2", "desk", "writer")):
                local[site, role] = 2000 + i*100 + j
                remote[site, role] = 4000 + i*100 + j
        config = topology.haproxy_config("a", local, remote)
        self.assertIn("server a 127.0.0.1:2000 check port 2001", config)
        self.assertIn("server b 127.0.0.1:4100 check port 4101", config)
        for slot, port in (("app1", 4102), ("app2", 4103)):
            self.assertIn(f"server {slot} 127.0.0.1:{port} check", config)
        self.assertIn("http-request return status 503 if writer_a writer_b", config)
        self.assertIn("http-request return status 503 unless writer_a or writer_b", config)
        keep = topology.haproxy_config("a", local, remote, app_ready="/management/gtg")
        self.assertEqual(keep.count("uri /management/gtg ver HTTP/1.1 hdr Host fastpath hdr Connection keep-alive"), 2)
        self.assertEqual(keep.count("http-check expect status 200"), 3)
        control = topology.haproxy_config("a", local, remote, app_probe="close", app_ready="/management/gtg")
        self.assertEqual(control.count("option httpchk GET /management/gtg"), 2)
        self.assertIn("http-request return status 503 if writer_a writer_b", keep)
