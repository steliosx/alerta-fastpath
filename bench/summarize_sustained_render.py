"""Verify a sustained-render result and summarize successful HTTP calls by endpoint and wheel."""
import argparse
import gzip
import json
import math
from pathlib import Path


def pct(values, q):
    return round(sorted(values)[math.ceil(q*len(values))-1], 3) if values else None


def summarize(raw):
    assert raw['before'] == 'b8bd741adaecc9a5a2874ee0d7c83933a8f73173'
    assert raw['after'] == '5f786bb0cd919f035605cab291843952f4aef1bd'
    expected_order = ['before','after','after','before','after','before','before','after']
    assert [p['arm'] for p in raw['phases']] == expected_order
    assert raw['page_size'] == 1000 and raw['fixture_alerts'] == 100000
    assert raw['offered_per_second'] == {'admin':8,'acme':8,'zabbix':12,'generic':12}
    assert len({x['sha256'] for x in raw['history_oracles'].values()}) == 2
    assert all(x['bytes'] > 100000 for x in raw['history_oracles'].values())
    rates, offsets = raw['offered_per_second'], raw['offset_fraction_of_interval']
    arms = {}
    for arm in ('before', 'after'):
        phases = [p for p in raw['phases'] if p['arm'] == arm]
        assert [p['pair'] for p in phases] == [1,2,3,4]
        endpoints = {}
        for lane, rate in rates.items():
            samples, finish_from_due, misses, errors, offered = [], [], 0, 0, 0
            by_pair = []
            for phase in phases:
                stats = phase['lanes'][lane]
                records = stats['requests']
                advertised = rate*raw['duration_seconds']
                assert stats['offered'] == advertised
                assert stats['missed'] >= 0
                assert len(records)+len(stats['errors'])+stats['missed'] == advertised
                seen = {r[0] for r in records}
                error_slots = {r[0] for r in stats['errors']}
                assert len(seen) == len(records) and len(error_slots) == len(stats['errors']) and not error_slots & seen
                assert all(0 <= slot < advertised for slot in seen | error_slots)
                assert [r[0] for r in records] == sorted(seen)
                assert all(r[2] > 0 and r[1]+.010 >= (r[0]+offsets[lane])*1000/rate for r in records)
                if lane in ('generic', 'zabbix'):
                    state = phase['durable'][lane]
                    assert state['ok'] and state['history_depth'] == 100
                    assert state['count_including_warmup'] == state['distinct_receipts_including_warmup'] == len(records)+1
                    assert state['history_sha256'] == raw['phases'][0]['durable'][lane]['history_sha256']
                phase_ms = [r[2] for r in records]
                nominal_ms = [r[1]+r[2]-(r[0]+offsets[lane])*1000/rate for r in records]
                samples.extend(phase_ms)
                finish_from_due.extend(nominal_ms)
                misses += stats['missed']
                errors += len(stats['errors'])
                offered += advertised
                by_pair.append({'success':len(records), 'miss':stats['missed'], 'errors':len(stats['errors']),
                                'p99_ms':pct(phase_ms, .99), 'p99_due_ms':pct(nominal_ms, .99)})
            endpoints[lane] = {'offered':offered, 'success':len(samples), 'miss':misses, 'errors':errors,
                               'p50_ms':pct(samples,.50), 'p95_ms':pct(samples,.95), 'p99_ms':pct(samples,.99),
                               'max_ms':max(samples), 'p99_due_ms':pct(finish_from_due,.99), 'by_pair':by_pair}
        seconds = sum(sum(p['worker_cpu_ticks']) for p in phases)/raw['linux_ticks_per_second']
        calls = sum(endpoint['success'] for endpoint in endpoints.values())
        arms[arm] = {'worker_cpu_seconds':round(seconds,3), 'success':calls,
                     'scheduled_seconds':len(phases)*raw['duration_seconds'],
                     'worker_cpu_ms_per_completed_request':round(1000*seconds/calls,3),
                     'worker_cpu_ms_per_completed_request_by_pair':[
                         round(1000*sum(p['worker_cpu_ticks'])/raw['linux_ticks_per_second'] /
                               sum(len(x['requests']) for x in p['lanes'].values()), 3) for p in phases],
                     'endpoints':endpoints}
    return arms


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('record', type=Path)
    args = parser.parse_args()
    opener = gzip.open if args.record.suffix == '.gz' else open
    with opener(args.record, 'rt') as fp:
        print(json.dumps(summarize(json.load(fp)), indent=2))
