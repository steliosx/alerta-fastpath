"""Check retained admissions/gates and summarize the matched installed-wheel pilot."""
from collections import defaultdict
import gzip
import hashlib
import json
from math import ceil
from pathlib import Path
from statistics import mean
import sys

SOURCES = ('e86670361f97fb53d0b9a362a67fa0088ae197fc', 'ed6795f5515b4aee264535214e05400fa332f0e1',
           '51730b84031ffa70b50823f72899da8632665638')
HASHES = {1000: 'f9d731eedada59052bff012a78b5cb3db68a43271c1bc545c9cddefe12a09bfa',
          100000: '135d162d1a85c6af14cbfdfc51812c8a6b506512bfc8c0fc8a5e25c019082a25'}
LANES = ('east_queue', 'west_queue', 'east_detail', 'ack_readback', 'sender_0', 'sender_1', 'sender_2', 'sender_3')
PROFILES = ('stock_original', 'stock_indexed_direct', 'stock_indexed_pgbouncer', 'fastpath_indexed_direct',
            'fastpath_indexed_pgbouncer', 'fastpath_indexed_native', 'fastpath_indexed_native_counts', 'fastpath_slim_queue')


def quantile(xs, p):
    return sorted(xs)[ceil(len(xs)*p)-1]


def audit(path):
    raw = path.read_bytes()
    data = json.loads(gzip.decompress(raw))
    smoke = data['rows'] == 1000
    assert hashlib.sha256(raw).hexdigest() == HASHES[data['rows']]
    assert tuple(data[k] for k in ('driver', 'stock', 'fastpath')) == SOURCES
    assert tuple(data[k] for k in ('workers', 'threads_per_worker', 'native_slots_per_worker', 'pgbouncer_server_cap')) == (2,4,4,8)
    expected = [(rep, rate, profile) for rep in range(1 if smoke else 2)
                for rate in ((32,) if smoke else (96,160) if rep == 0 else (160,96))
                for profile in (PROFILES if rep == 0 else reversed(PROFILES))]
    assert len(data['results']) == len(expected)
    grouped = defaultdict(list)
    for phase, (rep, rate, profile) in zip(data['results'], expected, strict=True):
        assert (phase['repetition'], phase['operations_per_second_offered'], phase['profile']) == (rep, rate, profile)
        assert phase['identical_tuned_layout'] == (profile != 'stock_original')
        assert phase['paired_counts'] == (profile == 'fastpath_indexed_native_counts')
        assert phase['foreign_control_http'] == 404 and set(phase['lanes']) == set(LANES)
        assert phase['observed']['wal_bytes'] > 0 and phase['observed']['worker_cpu_s'] > 0
        assert all(0 <= active <= total and parallel >= 0 for total,active,parallel in phase['observed']['pg_samples'])
        for i, lane in enumerate(LANES):
            row = phase['lanes'][lane]
            samples = row['samples']
            slots = [s[0] for s in samples]
            assert row['offered'] == len(range(i, rate*data['phase_seconds'], len(LANES)))
            assert slots == sorted(set(slots)) and 0 <= slots[0] <= slots[-1] < row['offered']
            assert len(samples) == row['completed'] == row['offered']-row['missed']
            assert all(0 < service <= end + 0.001 for _,end,service in samples)
            for key, idx in [('offer_to_result_ms',1),('service_ms',2)]:
                for p in (.50,.95,.99):
                    assert quantile([s[idx] for s in samples], p) == row[key][f'p{int(100*p)}']
        assert phase['verified_ack_histories'] == phase['lanes']['ack_readback']['completed']
        assert phase['verified_sender_receipts'] == sum(phase['lanes'][lane]['completed'] for lane in LANES if lane.startswith('sender'))
        grouped[rate,profile].append(phase)
    return data, grouped


def summarize(phases):
    def samples(lanes):
        return [s[1] for r in phases for lane in lanes for s in r['lanes'][lane]['samples']]
    all_latencies = samples(LANES)
    n = len(all_latencies)
    observations = [p['observed'] for p in phases]
    offers = sum(x['offered'] for p in phases for x in p['lanes'].values())
    return dict(completed=n, offers=offers, admission_pct=round(100*n/offers,2),
                p95_by_lane_ms=[round(quantile(samples(lanes),.95),2) for lanes in ([LANES[0]],[LANES[1]],[LANES[2]],[LANES[3]],LANES[4:])],
                admitted_by_lane=[len(samples(lanes)) for lanes in ([LANES[0]],[LANES[1]],[LANES[2]],[LANES[3]],LANES[4:])],
                cpu_s=round(mean(o['worker_cpu_s'] for o in observations),2),
                wal_per_phase=round(mean(o['wal_bytes'] for o in observations)),
                sessions=[o['added_db_sessions_including_observer_commands'] for o in observations],
                pg_sampled_max=[max(s[0] for s in o['pg_samples']) for o in observations],
                mean_service_ops_s=round(n/sum(p['seconds_observed'] for p in phases),2),
                pss_mib=round(mean(o['worker_pss_kib'] for o in observations)/1024,2))


if __name__ == '__main__':
    for path in map(Path,sys.argv[1:]):
        data, groups = audit(path)
        print(f"Verified {data['rows']} seeded alerts, {len(data['results'])} phases")
        for (rate,profile), phases in groups.items():
            print(rate,profile,json.dumps(summarize(phases),sort_keys=True))
