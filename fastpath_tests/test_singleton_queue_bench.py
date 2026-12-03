"""Offline checks of the singleton-tenant queue evidence gates."""

import importlib
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from flask import Flask
from alerta.models.token import Jwt

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "bench"), *sys.path]):
    trial = importlib.import_module("singleton_queue")


class Qualify(unittest.TestCase):
    def test_signed_principals_decode_under_the_real_application_verifier(self):
        app = Flask(__name__)
        app.config.update(SECRET_KEY="x" * 64, OAUTH2_CLIENT_ID=trial.AUDIENCE)
        auth = trial.credentials({"SECRET_KEY": app.secret_key}, "test-admin", "test-west")
        with app.test_request_context("/"):
            for name in ("east", "both", "empty"):
                parsed = Jwt.parse(auth[name].removeprefix("Bearer "))
                self.assertEqual(parsed.customers, trial.SCOPES[name])
                self.assertEqual(parsed.scopes, ["read:alerts"])

    def test_hint_guard_checks_original_auth_and_exact_same_customer(self):
        base = dict(where="customer=ANY(%(customers)s)", vars=dict(customers=["west"]))
        trial.check_shape(base, "west", False)
        with self.assertRaises(ValueError):
            trial.check_shape(base, "west", True)
        hinted = dict(
            where=base["where"] + " AND customer=%(_queue_single_customer)s",
            vars=dict(customers=["west"], _queue_single_customer="east"),
        )
        with self.assertRaisesRegex(ValueError, "bind changed"):
            trial.check_shape(hinted, "west", True)
        hinted["vars"]["_queue_single_customer"] = "west"
        trial.check_shape(hinted, "west", True)
        with self.assertRaisesRegex(ValueError, "Original visibility"):
            trial.check_shape(
                dict(where="customer=%(_queue_single_customer)s", vars=hinted["vars"]), "west", True
            )

    def test_second_page_order_and_group_counts_are_checked(self):
        ref = dict(count=21, first=[str(i) for i in range(20)], severity={"normal": 21}, status={"open": 21})
        page = dict(
            status="ok", alerts=[dict(id=str(i)) for i in range(10, 20)], more=True, nextCursor="next"
        )
        with patch.object(trial, "fetch", return_value=(200, page)):
            self.assertEqual(trial.request_case(1, "auth", "plain", "page", ref, 10, "previous")[1], "next")
            with self.assertRaises(ValueError):
                trial.request_case(1, "auth", "plain", "page", ref)
        with (
            patch.object(
                trial,
                "fetch",
                return_value=(
                    200,
                    dict(status="ok", total=21, severityCounts={"normal": 21}, statusCounts={"ack": 21}),
                ),
            ),
            self.assertRaises(ValueError),
        ):
            trial.request_case(1, "auth", "plain", "count", ref)
