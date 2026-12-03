"""Offline checks for wire identity, gzip negotiation and local namespace guards."""
import gzip
from hashlib import sha256
import os
import unittest
from unittest.mock import patch

from history_wan import namespace_cmd
from history_wan_client import verify


class HistoryWan(unittest.TestCase):
    def test_gzip_matches_the_authenticated_identity_bytes(self):
        plain = b'{"history":[]}'
        digest = sha256(plain).hexdigest()
        zipped = gzip.compress(plain)
        meta = {"length": str(len(zipped)), "encoding": "gzip", "vary": "Origin, Accept-Encoding"}
        self.assertEqual(verify(zipped, meta, "gzip", digest), plain)
        for changed in (dict(meta, vary="Origin"), dict(meta, length="1"), dict(meta, encoding="identity")):
            with self.assertRaises(ValueError):
                verify(zipped, changed, "gzip", digest)
        with self.assertRaisesRegex(ValueError, "differs"):
            verify(zipped, meta, "gzip", sha256(b"other customer").hexdigest())

    def test_identity_can_never_be_passed_off_as_negotiated_gzip(self):
        data = b"private synthetic tenant"
        meta = {"length": str(len(data)), "encoding": "identity", "vary": "Accept-Encoding"}
        self.assertEqual(verify(data, meta, "identity"), data)
        with self.assertRaises(ValueError):
            verify(data, meta, "gzip")

    def test_child_is_unprivileged_and_uses_only_the_specific_lab_namespace(self):
        with patch.dict(os.environ, FASTPATH_PG_BINDIR="/usr/lib/postgresql/16/bin"):
            args = namespace_cmd("fpwan-client-765", "/x/python", "/x/reader.py")
        self.assertEqual(args[:6], ["sudo", "-n", "ip", "netns", "exec", "fpwan-client-765"])
        self.assertIn("--clear-groups", args)
        self.assertIn(f"--reuid={os.getuid()}", args)
        with self.assertRaises(ValueError):
            namespace_cmd("default", "anything")


if __name__ == "__main__":
    unittest.main()
