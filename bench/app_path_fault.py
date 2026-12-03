"""A manually controlled, loopback-only TCP relay for a disposable HA application path."""

from contextlib import contextmanager
from select import select
from socket import SHUT_RDWR, create_connection
from socketserver import BaseRequestHandler, ThreadingTCPServer
from threading import Event, Lock, Thread
import time

HOST = "127.0.0.1"


def shutdown(sock):
    try:
        sock.shutdown(SHUT_RDWR)
    except OSError:
        pass


class Fault:
    def __init__(self):
        self.lock = Lock()
        self.sockets = set()
        self.online = True
        self.target = None
        self.held = Event()
        self.release = Event()
        self.upstream_status = None
        self.response_seen = None
        self.closed_connections = 0
        self.rejected_connections = 0

    def arm(self, method_and_path):
        if not method_and_path.startswith((b"POST /webhooks/", b"PUT /alert/")) or b"\r" in method_and_path:
            raise ValueError("Only a synthetic receiver or alert request line can be held")
        with self.lock:
            if self.target is not None or self.held.is_set():
                raise RuntimeError("One lost response per relay")
            self.target = method_and_path + b" "

    def match(self, data, progress):
        # Keep only an offset into the known synthetic request line when TCP fragments it.
        with self.lock:
            target = self.target
            if target is None:
                return False, 0
            prefix = target[progress:]
            if data.startswith(prefix):
                self.target = None
                return True, 0
            if prefix.startswith(data):
                return False, progress + len(data)
            return False, 0

    def register(self, *sockets):
        with self.lock:
            if not self.online:
                self.rejected_connections += 1
                return False
            self.sockets.update(sockets)
            return True

    def forget(self, *sockets):
        with self.lock:
            self.sockets.difference_update(sockets)

    def lose_response(self, status_prefix):
        parts = status_prefix.split(b" ", 2)
        self.upstream_status = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else None
        self.response_seen = time.monotonic()
        self.held.set()
        # Always discard this response, even if the trial ends before disconnect().
        self.release.wait(10)

    def disconnect(self):
        with self.lock:
            self.online = False
            active = list(self.sockets)
            self.closed_connections += len(active)
        for sock in active:
            shutdown(sock)
        self.release.set()

    def restore(self):
        with self.lock:
            self.online = True


@contextmanager
def faultable(target, fault):
    class Relay(ThreadingTCPServer):
        daemon_threads = True
        request_queue_size = 128
        allow_reuse_address = False

    class Connection(BaseRequestHandler):
        def handle(self):
            downstream = self.request
            if not fault.register(downstream):
                return
            upstream = None
            try:
                upstream = create_connection((HOST, target), timeout=2)
                if not fault.register(upstream):
                    return
                matched = False
                prefix_bytes = 0
                while True:
                    available, _, _ = select((upstream, downstream), (), (), 3)
                    if not available:
                        continue
                    for source in available:
                        buf = source.recv(65536)
                        if not buf:
                            return
                        if source is downstream:
                            if not matched:
                                matched, prefix_bytes = fault.match(buf, prefix_bytes)
                            upstream.sendall(buf)
                        elif matched:
                            status_line = buf[:20]
                            while len(status_line) < 16:
                                part = source.recv(16 - len(status_line))
                                if not part:
                                    break
                                status_line += part
                            fault.lose_response(status_line)
                            return
                        else:
                            downstream.sendall(buf)
            except (OSError, ValueError):
                return
            finally:
                fault.forget(downstream, upstream)
                if upstream is not None:
                    upstream.close()

    with Relay((HOST, 0), Connection) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield server.server_address[1]
        finally:
            fault.disconnect()
            server.shutdown()
            thread.join(3)
            if thread.is_alive():
                raise RuntimeError("Owned app relay failed to stop")
