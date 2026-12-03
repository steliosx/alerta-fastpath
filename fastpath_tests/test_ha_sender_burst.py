"""Offline evidence gates for queue pressure and real generic receiver reconciliation."""

from dataclasses import replace
from datetime import datetime, timezone
import importlib
from pathlib import Path
from queue import Full
import sys
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "bench"), *sys.path]):
    burst = importlib.import_module("ha_sender_burst")
    topology = importlib.import_module("ha_topology")


class BurstTest(unittest.TestCase):
    def setUp(self):
        self.time = datetime(2026, 12, 3, tzinfo=timezone.utc)
        self.receipt = burst.make_receipt(0, self.time)
        self.report = burst.Delivery(self.receipt, 0, 0, state="accepted", app="a-app2", alert_id="alert",
                                     server_receipt="internal1")

    def row(self, **changes):
        entry = dict(id="alert", customer="west", resource=self.receipt.resource, value=self.receipt.provider_id,
                     text=self.receipt.source_sent_utc, duplicates=0, last_receive_id="internal1", history=1)
        entry.update(changes)
        return tuple(entry.values())

    def test_same_resource_tenant_pair_keeps_independent_provider_ids_and_scopes(self):
        other = burst.make_receipt(1, self.time)
        self.assertEqual(self.receipt.resource, other.resource)
        self.assertNotEqual(self.receipt.provider_id, other.provider_id)
        self.assertNotEqual(self.receipt.tenant, other.tenant)
        self.assertEqual(self.receipt.payload()["sent"], self.receipt.source_sent_utc)

    def test_replay_and_unknown_copy_have_independent_persistence_dispositions(self):
        replay = replace(self.report, copy=1, server_receipt="internal2")
        r = burst.receipt_ledger([self.report, replay], [self.row(duplicates=1, last_receive_id="internal2")])
        self.assertEqual((r["confirmed_accepted_copies"], r["errors"]), (2, []))
        unknown = replace(replay, state="uncertain", server_receipt=None)
        r = burst.receipt_ledger([self.report, unknown], [self.row(duplicates=1, last_receive_id="unknown")])
        self.assertEqual((r["confirmed_accepted_copies"], r["uncertain_applied_copies"], r["errors"]), (1, 1, []))

    def test_changed_receipt_fields_missing_rows_and_extra_duplicates_fail(self):
        for rows in ([], [self.row(customer="east")], [self.row(text="wrong")], [self.row(duplicates=1)],
                     [self.row(last_receive_id="other")], [self.row(history=0)], [self.row(), self.row()]):
            self.assertTrue(burst.receipt_ledger([self.report], rows)["errors"])
        self.assertTrue(burst.receipt_ledger([self.report, self.report], [self.row(duplicates=1)])["errors"])

    def test_fifo_age_and_inflight_age_survive_bounded_rejection(self):
        first = replace(self.report, offered_ms=1, finished_ms=14, dispatch_ms=7)
        second = replace(self.report, state="queue_full", offered_ms=2)
        with patch.object(burst, "elapsed", side_effect=[1.5, 6.5]):
            q = burst.SenderQueue(1, 0)
            q.put_nowait(first)
            with self.assertRaises(Full):
                q.put_nowait(second)
            self.assertIs(q.get_nowait(), first)
        report = burst.queue_metrics([first, second])
        self.assertEqual((report["peak_oldest_waiting_ms"], report["peak_oldest_unfinished_ms"]), (5, 13))
        self.assertEqual((report["max_waiting_jobs"], report["client_admitted"], report["offered"]), (1, 1, 2))

    def test_reserved_routers_partition_the_same_two_workers(self):
        slots = ["pg", "rest", "app1", "app2", "desk", "writer"]
        ports = {(site, role): 1000 + i*100+j for i, site in enumerate(("a", "b")) for j, role in enumerate(slots)}
        remote = {key: port+1000 for key, port in ports.items()}
        cfg = topology.haproxy_config("a", ports, remote, reserve_workers=True)
        self.assertIn("use_backend senders_a if is_sender writer_a", cfg)
        for site in ("a", "b"):
            desks = cfg.split("\nbackend apps_"+site+"\n")[1].split("\nbackend ")[0]
            senders = cfg.split("\nbackend senders_"+site+"\n")[1].split("\nbackend ")[0]
            self.assertIn("server app1 ", desks)
            self.assertNotIn("server app2 ", desks)
            self.assertIn("server app2 ", senders)
            self.assertNotIn("server app1 ", senders)
        self.assertEqual(cfg.count("hdr Connection keep-alive"), 4)
        self.assertFalse(burst.worker_matches("a-app2", True, "desk"))
        self.assertFalse(burst.worker_matches("b-app2", True, "sender"))
