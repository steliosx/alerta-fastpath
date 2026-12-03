"""Reconcile sustained WAN receipts and reconstruct open-loop backlogs from HTTP completions."""
import argparse
from bisect import bisect_right
import gzip
import json
from pathlib import Path

from audit_wan_sender_flush import SOURCE, WHEEL, check_arm, metrics, require

OFFERS = [*range(0, 10000, 125), *range(10000, 22000, 6), *range(22000, 32000, 125)]
URGENT = list(range(500, 32000, 1000))


def backlog_trace(offers, ends):
    """Number outstanding after each timestamp; simultaneous arrival and completion net out."""
    changes = {}
    for at in offers:
        changes[at] = changes.get(at, 0) + 1
    for at in ends:
        changes[at] = changes.get(at, 0) - 1
    trace = []
    current = 0
    for at, change in sorted(changes.items()):
        current += change
        require(current >= 0, 'completion before offer')
        trace.append((at, current))
    require(current == 0, 'final offered/finished mismatch')
    return trace


def summarize(arm):
    old = check_arm(arm, OFFERS, URGENT)
    pause = arm['pause']
    acquired, released = pause['acquired'], pause['released']
    require(16000 <= acquired <= 17000 and 1199 <= released - acquired <= 2000, 'writer stall')
    records = [(i, b['dispatch'], b['finish']) for b in arm['batches'] for i in b['offered']]
    require([r[0] for r in records] == list(range(len(OFFERS))), 'generic receipt ordinals')
    starts = [r[1] for r in records]
    ends = [r[2] for r in records]
    latencies = [end - offered for offered, end in zip(OFFERS, ends)]
    outstanding = backlog_trace(OFFERS, ends)
    waiting = backlog_trace(OFFERS, starts)

    def at_time(series, at):
        i = bisect_right(series, (at, float('inf'))) - 1
        return series[i][1] if i >= 0 else 0

    def drain(at):
        return round(max(0, max(ends[i] for i, offer in enumerate(OFFERS) if offer <= at) - at), 2)

    def next_empty(at):
        return 0 if not at_time(outstanding, at) else round(next(t for t, n in outstanding if t > at and n == 0) - at, 2)

    def interval(start, end):
        finished = [b for b in arm['batches'] if start <= b['finish'] < end]
        busy_slot_ms = sum(max(0, min(end, b['finish']) - max(start, b['dispatch'])) for b in arm['batches'])
        slots = 4 if arm['policy'] == 'short4' else 2
        return dict(acknowledged=sum(len(b['ids']) for b in finished),
                    receipts_per_s=round(sum(len(b['ids']) for b in finished) * 1000 / (end - start), 2),
                    occupied_slot_time_pct=round(100 * busy_slot_ms / (slots * (end - start)), 2))

    ranges = {'quiet_start': (0, 10000), 'busy': (10000, 22000), 'quiet_return': (22000, 32000),
              'quiet_last5': (27000, 32000), 'all': (0, 32000)}
    phases = {}
    for key, (start, end) in ranges.items():
        values = [value for due, value in zip(OFFERS, latencies) if start <= due < end]
        phases[key] = dict(metrics(values), n=len(values), over250=sum(v > 250 for v in values))
    off_lock_urgent = [z['finish'] - z['due'] for z in arm['urgent'] if 10000 <= z['due'] < 22000
                       and not (z['dispatch'] < released and z['finish'] > acquired)]
    return dict(site=arm['site'], policy=arm['policy'], phases=phases, sizes=old['sizes'],
                busy_urgent_outside_lock=metrics(off_lock_urgent),
                urgent_over_250=sum(v > 250 for v in old['urgent_readback_ms']),
                requests=old['requests'], urgent=metrics(old['urgent_readback_ms']),
                urgent_n=len(arm['urgent']), overlap_stall=sum(z['dispatch'] < released and z['finish'] > acquired for z in arm['urgent']),
                pause=pause, generic_deadline_misses=old['deadline_over_250'],
                peak_outstanding=max(v for _, v in outstanding), peak_not_dispatched=max(v for _, v in waiting),
                outstanding_on_lock=at_time(outstanding, acquired), outstanding_on_release=at_time(outstanding, released),
                window_12_to_15s=interval(12000,15000), window_19_to_22s=interval(19000,22000), outstanding_at_quiet=at_time(outstanding, 22000),
                clear_pre_release_offers_ms=drain(released), clear_busy_offers_after_quiet_ms=round(max(0, max(ends[80:2080]) - 22000), 2),
                next_empty_after_release_ms=next_empty(released), final_drain_ms=round(max(ends)-OFFERS[-1],2),
                producer_jitter=old['generic_latencies']['jitter'],
                rows_per_member=len(arm['rows']), physical_sha256=arm['sha256']['a'], foreign=arm['foreign'])


def analyze(raw):
    require(raw['source'] == SOURCE and raw['wheel'] == WHEEL and raw['files'] == 124, 'wheel')
    require(raw['events'] == len(OFFERS) and raw['slots'] in (2,[2,4]) and raw['budget_ms'] == 250, 'schedule')
    slot_study = raw['slots'] == [2,4]
    policies = {'short':[4,24], 'short4':[4,24]} if slot_study else {'short':[4,24], 'available':[4,None]}
    require(raw['policies'] == policies, 'policies')
    require(abs(raw['calibration']['remote'] - raw['calibration']['local'] - 50) <= 15, 'WAN calibration')
    order = raw['order']
    wanted = list(policies) if order == 'forward' else list(reversed(policies))
    require(order in ('forward','reverse') and [a['policy'] for a in raw['arms']] == wanted, 'order')
    require(all(a['rate']=='sustained' and a['site']=='b' for a in raw['arms']), 'remote schedule')
    return dict(order=order, arms=[summarize(a) for a in raw['arms']])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archives', nargs='+', type=Path)
    args = parser.parse_args()
    for path in args.archives:
        with gzip.open(path, 'rt') as handle:
            print(json.dumps(analyze(json.load(handle)), indent=2))
