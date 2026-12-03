"""Regression for closing a disposable WAN relay while its peers still own open sockets."""

from contextlib import ExitStack
import socket
import threading
import time
import unittest

from site_placement import delayed_tcp


class RelayCleanupTest(unittest.TestCase):
    def test_open_halfclosed_and_unreading_clients_are_closed_by_relay(self):
        with ExitStack() as outer:
            upstream = outer.enter_context(socket.socket())
            upstream.bind(("127.0.0.1", 0))
            upstream.listen(10)
            upstream.settimeout(3)
            before = {
                t.ident for t in threading.enumerate() if t.name == "lab-wan-relay"
            }
            with delayed_tcp(upstream.getsockname()[1], 50) as port:
                clients = []
                peers = []
                for _ in range(3):
                    clients.append(
                        outer.enter_context(
                            socket.create_connection(("127.0.0.1", port), 2)
                        )
                    )
                    peer, _ = upstream.accept()
                    peers.append(outer.enter_context(peer))
                # One half-closes. Another never reads the response. A third stays idle.
                clients[0].shutdown(socket.SHUT_WR)
                peers[1].sendall(b"x" * 8192)
                started = time.monotonic()
            self.assertLess(time.monotonic() - started, 3)
            self.assertEqual(
                {t.ident for t in threading.enumerate() if t.name == "lab-wan-relay"},
                before,
            )
            clients[2].settimeout(1)
            self.assertEqual(clients[2].recv(1), b"")
