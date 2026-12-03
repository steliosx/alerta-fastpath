"""Check integrity and compute per-lane distributions in a PostgreSQL-version trial."""
import argparse
import gzip
import json
import math
from pathlib import Path


PRODUCT = '4277a04969847153e88880839db7a62089ea5a07'
ORDER = ['18', '19', '19', '18', '19', '18', '18', '19']


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def percentile(values, rank):
    return round(sorted(values)[math.ceil(rank * len(values)) - 1], 3) if values else None


def verify(raw):
    phases = raw['phases']
    require(raw['application'] == PRODUCT and raw['fixture_alerts'] == 100000 and raw['page_size'] == 1000,
            'Unexpected application or data size')
    require([p['major'] for p in phases] == ORDER and [p['pair'] for p in phases] == [1,1,2,2,3,3,4,4],
            'Unexpected phase order')
    for p in phases:
        require(p['server_version_num'] == {'18':180007, '19':190000}[p['major']], 'Server version mismatch')
        require(p['ack']['first'] == p['ack']['replay'] == [200,'completed'] and p['ack']['changed_payload_http'] == 409
                and p['ack']['foreign_write_http'] == p['ack']['foreign_read_http'] == 404
                and p['ack']['target_history_before_after'][1] == p['ack']['target_history_before_after'][0] + 1
                and p['ack']['matching_ack_entries'] == 1 and p['ack']['receipts'] == {'completed':1},
                'Idempotency/tenant failure')
        require(p['fixture_by_customer'] == phases[0]['fixture_by_customer'] and p['history_oracles'] == phases[0]['history_oracles']
                and sum(group[1] for group in p['fixture_by_customer']) == 100000, 'Unequal seed or returned history')
        require(len(set(x['sha256'] for x in p['history_oracles'].values())) == 2, 'Wrong scoped responses')
        for lane, rate in raw['rates'].items():
            data = p['lanes'][lane]
            calls = data['requests']
            success_slots = [r[0] for r in calls]
            failed_slots = [r[0] for r in data['errors']]
            offered = data['offered']
            require(offered == rate * raw['duration_seconds'] and len(calls) + len(failed_slots) + data['missed'] == offered,
                    'Invalid offered/accepted denominator')
            require(data['missed'] >= 0 and len(set(success_slots + failed_slots)) == len(calls) + len(failed_slots)
                    and success_slots == sorted(success_slots)
                    and all(0 <= slot < offered for slot in success_slots + failed_slots), 'Duplicated or invalid slot')
            require(all(elapsed > 0 and start + .01 >= 1000*(slot+raw['offsets'][lane])/rate
                        for slot,start,elapsed in calls), 'Invalid request timing')
            if lane in ('zabbix', 'generic'):
                state = p['durable'][lane]
                require(state['ok'] and state['history_depth'] == 100 and state['distinct_receipts_including_warmup']
                        == state['count_including_warmup'] == len(calls)+1, 'Committed sender state disagrees')


def summarize(raw):
    verify(raw)
    output = {}
    for version in ('18','19'):
        records = [r for r in raw['phases'] if r['major'] == version]
        endpoints = {}
        for name, rate in raw['rates'].items():
            items = [r['lanes'][name] for r in records]
            samples = [call for item in items for call in item['requests']]
            ms = [call[2] for call in samples]
            from_due = [start+elapsed-1000*(slot+raw['offsets'][name])/rate for slot,start,elapsed in samples]
            endpoints[name] = {'completed':len(samples), 'missed':sum(x['missed'] for x in items),
                               'errors':sum(len(x['errors']) for x in items), 'p50_ms':percentile(ms,.5),
                               'p95_ms':percentile(ms,.95), 'p99_ms':percentile(ms,.99),
                               'p99_including_launch_delay_ms':percentile(from_due,.99),
                               'p99_by_round':[percentile([s[2] for s in x['requests']],.99) for x in items]}
        output[version] = {'endpoints':endpoints, 'application_worker_cpu_seconds':
                           round(sum(sum(p['worker_cpu_ticks']) for p in records)/raw['linux_ticks_per_second'],3),
                           'startup_warm_measure_shutdown_wal_bytes':[p['wal_bytes'] for p in records],
                           'database_deltas_including_warmup':{k:sum(r['database_counter_delta'][k] for r in records)
                                                               for k in records[0]['database_counter_delta']}}
    return output


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('sample', type=Path)
    args = parser.parse_args()
    opener = gzip.open if args.sample.suffix == '.gz' else open
    with opener(args.sample, 'rt') as stream:
        print(json.dumps(summarize(json.load(stream)), indent=2))
