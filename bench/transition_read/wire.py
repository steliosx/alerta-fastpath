"""Untimed libpq simple-query observer on two private Unix sockets; keep only aggregate synthetic data."""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import re
import socket
import socketserver
import struct
import threading


def exact(stream, count):
    data = bytearray()
    while len(data) < count:
        part = stream.recv(count-len(data))
        if not part:
            raise EOFError
        data.extend(part)
    return bytes(data)


def frame(stream):
    header = exact(stream, 5)
    size = struct.unpack('!I',header[1:])[0]
    if not 4 <= size <= 16*1024*1024:
        raise ValueError('Unexpected PostgreSQL frame size')
    return header[:1], header, exact(stream,size-4)


def classify(payload):
    text = ' '.join(payload.decode('utf-8').lower().strip('\x00').split())
    if text.startswith('explain '):
        return None
    if ('from alerts, unnest(history[' not in text or 'h.event=' not in text
            or 'any(correlate)' not in text or 'order by update_time desc' not in text):
        return None
    match = re.search(r'limit (\d+) offset 0$', text)
    if not match:
        raise ValueError('Unexpected transition-history SQL limit')
    return int(match.group(1))


class State:
    def __init__(self):
        self.results = []
        self.errors = []
        self.lock = threading.Lock()

    def mark(self):
        with self.lock:
            if self.errors:
                raise RuntimeError(self.errors)
            return len(self.results)

    def since(self, mark):
        with self.lock:
            if self.errors:
                raise RuntimeError(self.errors)
            return self.results[mark:]


def row_customer(data):
    fields=struct.unpack('!H',data[:2])[0]
    if fields!=18:
        raise ValueError(f'Unexpected transition-history field count {fields}')
    offset=2
    for i in range(fields):
        n=struct.unpack('!i',data[offset:offset+4])[0]; offset+=4
        if i==7:
            return None if n==-1 else data[offset:offset+n].decode('utf-8')
        if n>=0:
            offset+=n


@contextmanager
def proxy(target, directory, port):
    directory.mkdir(mode=0o700)
    address=str(directory / f'.s.PGSQL.{port}')
    state=State()
    class Handler(socketserver.BaseRequestHandler):
        def handle(self):
            client=self.request
            with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as pg:
                pg.connect(str(target))
                current=None
                try:
                    size=exact(client,4)
                    n=struct.unpack('!I',size)[0]
                    if not 8<=n<=65536:
                        raise ValueError('Unexpected startup packet')
                    pg.sendall(size+exact(client,n-4))
                    def downstream():
                        nonlocal current
                        try:
                            while True:
                                kind,header,body=frame(pg)
                                if current is not None:
                                    current['backend_bytes']+=len(header)+len(body)
                                    if kind==b'D':
                                        current['rows']+=1
                                        current['datarow_bytes']+=len(header)+len(body)
                                        if row_customer(body)!='east':
                                            raise ValueError('Foreign tenant in transition-query wire result')
                                        if current['rows']<=2:
                                            current['first_two'].append(sha256(body).hexdigest())
                                    if kind==b'Z':
                                        with state.lock:
                                            state.results.append(current)
                                        current=None
                                client.sendall(header+body)
                        except (EOFError,OSError):
                            pass
                        except Exception as e:
                            with state.lock:
                                state.errors.append(type(e).__name__+': '+str(e))
                        finally:
                            try:
                                client.shutdown(socket.SHUT_RDWR)
                            except OSError:
                                pass
                    reader=threading.Thread(target=downstream,daemon=True); reader.start()
                    try:
                        while True:
                            kind,header,body=frame(client)
                            if kind==b'Q':
                                limit=classify(body)
                                if limit is not None:
                                    current={'limit':limit,'rows':0,'datarow_bytes':0,'backend_bytes':0,'first_two':[]}
                            pg.sendall(header+body)
                    finally:
                        try:
                            pg.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                        reader.join(2)
                except (EOFError,OSError):
                    pass
                except Exception as e:
                    with state.lock:
                        state.errors.append(type(e).__name__+': '+str(e))
    class Server(socketserver.ThreadingUnixStreamServer):
        daemon_threads=True
    with Server(address,Handler) as server:
        worker=threading.Thread(target=server.serve_forever,daemon=True);worker.start()
        try:
            yield state
        finally:
            server.shutdown();worker.join(2)
