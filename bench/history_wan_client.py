"""Unprivileged HTTP/1.1 client for the disposable two-namespace history experiment."""

import argparse
import gzip
from hashlib import sha256, shake_256
from http.client import HTTPConnection
import itertools
import json
from pathlib import Path
import re
from statistics import median
import subprocess
from time import perf_counter_ns

from history_projection_http import timings, validate_body

ADDRESS = "192.0.2.1"
ASSET_SIZE = 4 * 1024 * 1024
MAX_ENTITY = 2 * 1024 * 1024
SIZES = (10, 1000)
ARMS = ("stock", "integrated")
CONNECTIONS = ("fresh", "reused")
ENCODINGS = ("identity", "gzip")


def connection(port):
    return HTTPConnection(ADDRESS, port, timeout=30)


def elapsed(start, end):
    return round((end - start) / 1_000_000, 3)


def calibrate(port):
    probe = subprocess.check_output(["ping", "-n", "-i", "0.2", "-c", "12", "-W", "2", ADDRESS], text=True)
    samples = [float(v) for v in re.findall(r"time=([\d.]+) ms", probe)]
    if len(samples) != 12 or not 45 <= median(samples) <= 65:
        raise ValueError(f"RTT calibration failed: {samples}")
    digest = sha256(shake_256(b"public synthetic calibration").digest(ASSET_SIZE)).digest()
    transfers = []
    with_connection = connection(port)
    try:
        for _ in range(3):
            with_connection.request("GET", "/probe")
            response = with_connection.getresponse()
            leading = response.read(1)
            start = perf_counter_ns()
            tail = response.read(ASSET_SIZE)
            duration = (perf_counter_ns() - start) / 1e9
            if response.status != 200 or len(tail) != ASSET_SIZE - 1 or sha256(leading + tail).digest() != digest:
                raise ValueError("Corrupt or incomplete calibration response")
            transfers.append(round(len(tail) * 8 / duration / 1e6, 3))
    finally:
        with_connection.close()
    if not 8 <= median(transfers) <= 10.5:
        raise ValueError(f"Downlink calibration failed: {transfers} Mbit/s")
    return {"icmp_rtt_ms": samples, "http_probe_bytes": ASSET_SIZE, "http_downlink_mbit_s": transfers}


def request(conn, size, encoding, key):
    headers = {"Accept": "application/json", "Accept-Encoding": encoding}
    if key is not None:
        headers["Authorization"] = "Key " + key
    start = perf_counter_ns()
    conn.request("GET", f"/alerts/history?page-size={size}", headers=headers)
    response = conn.getresponse()
    received = perf_counter_ns()
    wire = response.read(MAX_ENTITY + 1)
    end = perf_counter_ns()
    if len(wire) > MAX_ENTITY:
        raise ValueError("Response exceeded the lab limit")
    meta = {
        "encoding": response.getheader("Content-Encoding") or "identity",
        "vary": response.getheader("Vary", ""),
        "cache_control": response.getheader("Cache-Control", ""),
        "length": response.getheader("Content-Length"),
    }
    return response.status, wire, meta, {
        "headers_ms": elapsed(start, received), "remaining_body_ms": elapsed(received, end),
        "total_ms": elapsed(start, end), "encoded_entity_bytes": len(wire),
    }


def verify(wire, meta, encoding, expected_hash=None):
    if meta["encoding"].lower() != encoding or int(meta["length"] or -1) != len(wire):
        raise ValueError("Negotiated encoding or entity length changed")
    if encoding == "gzip" and "accept-encoding" not in {x.strip().lower() for x in meta["vary"].split(",")}:
        raise ValueError("Negotiated gzip response lacks Vary: Accept-Encoding")
    body = gzip.decompress(wire) if encoding == "gzip" else wire
    if len(body) > MAX_ENTITY or (expected_hash and sha256(body).hexdigest() != expected_hash):
        raise ValueError("Decoded JSON differs from the authenticated identity response")
    return body


def measure(spec):
    ports, key = spec["ports"], spec["key"]
    results = {"calibration": calibrate(spec["calibration"]), "bodies": {}, "measurements": {}}
    digests = {}
    # The stock arm provides the full byte oracle after its rows have been checked
    # against independent SQL. Both deployments serve the same configured BASE_URL.
    for arm in ARMS:
        c = connection(ports[arm])
        try:
            if request(c, 10, "identity", None)[0] not in (401, 403):
                raise ValueError("Anonymous history was visible")
            for size in SIZES:
                expected = [tuple(row) for row in spec["expected"][:size]]
                for encoding in ENCODINGS:
                    code, wire, meta, _ = request(c, size, encoding, key)
                    if code != 200:
                        raise ValueError(f"HTTP {code} during {arm} correctness check")
                    body = verify(wire, meta, encoding, digests.get(size))
                    validate_body(body, "acme", expected)
                    digests[size] = sha256(body).hexdigest()
                    results["bodies"][f"{arm}/{size}/{encoding}"] = {
                        "decoded_bytes": len(body), "encoded_entity_bytes": len(wire), "decoded_sha256": digests[size],
                        "vary": meta["vary"], "cache_control": meta["cache_control"],
                    }
        finally:
            c.close()
    cases = list(itertools.product(ARMS, SIZES, ENCODINGS, CONNECTIONS))
    persistent = {arm: connection(port) for arm, port in ports.items()}
    try:
        sockets = {}
        for arm, c in persistent.items():
            code, wire, meta, _ = request(c, 10, "identity", key)
            if code != 200 or not c.sock:
                raise ValueError("HTTP/1.1 keep-alive warmup failed")
            verify(wire, meta, "identity", digests[10])
            sockets[arm] = c.sock
        for rep in range(spec["pairs"]):
            # Reverse arm order on adjacent pairs and rotate size/encoding/connection.
            ordered = list(itertools.product(SIZES, ENCODINGS, CONNECTIONS))
            ordered = ordered[rep % len(ordered):] + ordered[:rep % len(ordered)]
            for n, (size, encoding, mode) in enumerate(ordered):
                for arm in ARMS if (rep + n) % 2 == 0 else reversed(ARMS):
                    c = persistent[arm] if mode == "reused" else connection(ports[arm])
                    try:
                        code, wire, meta, sample = request(c, size, encoding, key)
                        if code != 200:
                            raise ValueError(f"HTTP {code} during measurement")
                        verify(wire, meta, encoding, digests[size])
                        if mode == "reused" and c.sock is not sockets[arm]:
                            raise ValueError("The client silently reopened a persistent socket")
                        name = f"{arm}/{size}/{encoding}/{mode}"
                        results["measurements"].setdefault(name, []).append(sample)
                    finally:
                        if mode == "fresh":
                            c.close()
    finally:
        for c in persistent.values():
            c.close()
    if len(results["measurements"]) != len(cases):
        raise ValueError("Incomplete case matrix")
    for name, samples in list(results["measurements"].items()):
        if len(samples) != spec["pairs"]:
            raise ValueError("Incomplete timed case")
        summary = {k: timings([x[k] for x in samples]) for k in ("total_ms", "headers_ms", "remaining_body_ms")}
        # Raw fields permit recomputing other quantiles or scrutinizing a slow pair.
        for stats in summary.values():
            stats.pop("samples_ms")
        results["measurements"][name] = dict(samples=samples, summary=summary)
    return results


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("spec", type=Path)
    print(json.dumps(measure(json.loads(p.parse_args().spec.read_text()))))
