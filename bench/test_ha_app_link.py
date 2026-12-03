from copy import deepcopy
import gzip
import json
from pathlib import Path
from socket import SHUT_RDWR
import unittest
from unittest.mock import Mock, patch
from contextlib import ExitStack
from app_path_fault import Fault
from audit_ha_app_link import audit
from ha_app_link import EdgeLab, phase
from ha_topology import Topology


class LinkTest(unittest.TestCase):
    def test_cut_handles_are_local_and_admission_resumes(self):
        f = Fault()
        owned, other = Mock(), Mock()
        self.assertTrue(f.register(owned))
        f.disconnect()
        owned.shutdown.assert_called_once_with(SHUT_RDWR)
        other.shutdown.assert_not_called()
        self.assertFalse(f.register(other))
        f.restore()
        self.assertTrue(f.register(other))
        f.forget(owned, other)
        self.assertFalse(f.sockets)

    def test_single_held_write_matches_split_path_and_excludes_health(self):
        f = Fault()
        f.arm(b"PUT /alert/fixture/action")
        self.assertEqual(f.match(b"GET /management/gtg HTTP/1.1\r\n", 0), (False, 0))
        hit, pos = f.match(b"PUT /al", 0)
        self.assertFalse(hit)
        self.assertEqual(f.match(b"ert/fixture/action HTTP/1.1\r\n", pos), (True, 0))
        self.assertEqual(
            f.match(b"PUT /alert/fixture/action HTTP/1.1\r\n", 0), (False, 0)
        )

    def test_only_remote_a_app_routes_use_faultable_link(self):
        lab = object.__new__(EdgeLab)
        lab.links = {"app1": Fault(), "app2": Fault()}
        with (
            patch.object(Topology, "remote_path", return_value=10),
            patch("ha_app_link.faultable") as factory,
        ):
            factory.return_value.__enter__.return_value = 20
            with ExitStack() as stack:
                for site, kind in (
                    ("a", "pg"),
                    ("a", "rest"),
                    ("b", "app1"),
                    ("b", "app2"),
                ):
                    self.assertEqual(lab.remote_path(stack, site, kind), 10)
                self.assertFalse(factory.called)
                for k in ("app1", "app2"):
                    self.assertEqual(lab.remote_path(stack, "a", k), 20)
            self.assertEqual(factory.call_count, 2)

    def test_boundary_crossing_is_reported(self):
        self.assertEqual(phase(0, 9, 10, 20, 30, 40, 50), "before")
        self.assertEqual(phase(10, 19, 10, 20, 30, 40, 50), "cut")
        self.assertEqual(phase(9, 11, 10, 20, 30, 40, 50), "boundary")
        self.assertEqual(phase(31, 35, 10, 20, 30, 40, 50), "sender_reconnect")
        self.assertEqual(phase(41, 46, 10, 20, 30, 40, 50), "desk_recovery")
        self.assertEqual(phase(51, 52, 10, 20, 30, 40, 50), "after")


class EvidenceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        file = (
            Path(__file__).with_name("results")
            / "2026-12-03-ha-app-link-rehearsal.json.gz"
        )
        with gzip.open(file, "rt") as stream:
            cls.first, cls.second = json.load(stream)["profiles"]

    def test_original_rehearsal_retains_its_failed_readiness_verdict(self):
        self.assertEqual(audit(self.first)["issues"], ["failed driver gate"])
        self.assertEqual(audit(self.second)["verdict"], "PASS")

    def test_validator_detects_equal_but_duplicated_two_member_rows(self):
        forged = deepcopy(self.second)
        for site in ("a", "b"):
            forged["member_sender_rows"][site][0][5] += 1
        self.assertIn(
            "provider row does not contain exactly one aligned effect",
            audit(forged)["issues"],
        )

    def test_validator_rejects_reissued_ambiguous_sender(self):
        forged = deepcopy(self.second)
        first = next(
            r
            for r in forged["raw_deliveries"]
            if r["receipt"]["provider_id"] == forged["withheld_sender_provider_id"]
        )
        forged["raw_deliveries"].append(deepcopy(first))
        self.assertIn(
            "withheld 201 repeated or reported to client", audit(forged)["issues"]
        )


class ProbeCounterTest(unittest.TestCase):
    def test_only_application_slots_and_two_writer_roles_survive_stats_parsing(self):
        from app_health_observer import runtime_rows, settled

        cols = ["# pxname,svname,type,status,chkfail,chkdown,"]
        for group, role, status in (
            ("apps_a", "app1", "UP"),
            ("apps_b", "app1", "UP"),
            ("senders_a", "app2", "UP"),
            ("senders_b", "app2", "UP"),
            ("writable", "a", "UP"),
            ("writable", "b", "DOWN"),
        ):
            cols.append(f"{group},{role},2,{status},2,1,")
        cols.append("writable,BACKEND,1,UP,,,")
        rows = runtime_rows("\n".join(cols))
        self.assertEqual(len(rows), 6)
        self.assertTrue(settled({"a": rows, "b": rows}))
        rows["apps_a/app1"]["status"] = "UP 1/2"
        self.assertFalse(settled({"a": rows, "b": rows}))

    def test_counts_differenced_over_same_elapsed_interval(self):
        from app_health_observer import WORKERS, delta

        a = dict(
            at_ms=100,
            gtg_sql=8,
            gtg_exec_ms=1,
            all_app_sql=24,
            workers={w: {"200": 2} for w in WORKERS},
            states={"a": {"apps_a/app1": {"failed": 0, "down": 0}}},
        )
        b = deepcopy(a)
        b.update(at_ms=2100, gtg_sql=16, gtg_exec_ms=2.5, all_app_sql=48)
        for row in b["workers"].values():
            row["200"] += 2
        b["states"]["a"]["apps_a/app1"]["down"] = 1
        r = delta(a, b)
        self.assertEqual(
            (r["sql_per_sec"], r["gtg_exec_ms"], sum(r["workers_200"].values())),
            (4.0, 1.5, 8),
        )
        self.assertEqual(r["proxy_changes"]["a/apps_a/app1"], {"failed": 0, "down": 1})

    def test_gunicorn_counts_only_completed_health_request(self):
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        from ha_gtg_counter import post_request

        with (
            TemporaryDirectory() as tmp,
            patch.dict("os.environ", {"LAB_APP": "a-app1"}),
        ):
            w = SimpleNamespace(cfg=SimpleNamespace(chdir=tmp))
            response = SimpleNamespace(status="200 OK")
            post_request(w, None, {"PATH_INFO": "/alerts/queue"}, response)
            self.assertEqual(list(Path(tmp).iterdir()), [])
            post_request(w, None, {"PATH_INFO": "/management/gtg"}, response)
            self.assertEqual((Path(tmp) / "a-app1.gtg").read_text(), "200\n")
