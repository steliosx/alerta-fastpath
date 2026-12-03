"""Recheck physical counters, coverage and rates from a compressed traffic-factorial report."""
import argparse
from collections import Counter, defaultdict
import gzip
from itertools import product
import json
from math import ceil
from pathlib import Path


def percentile(numbers, pct):
    return round(sorted(numbers)[ceil(len(numbers)*pct)-1], 3) if numbers else None


def summarize(report):
    groups = defaultdict(list)
    for p in report['phases']:
        groups[p['conditioning'], p['mode'], p['arm']].append(p)
    large = report['rows'] == 100000
    if large:
        assert set(groups) == set(product(('original','frozen_warm'),('desk_only','sender_only','mixed','mixed_paced'),
                                          ('flat_unindexed','flat_indexed','indexed_read')))
        assert all([p['order'] for p in groups[k]] == [0,1] for k in groups)
    cells = []
    for (conditioning, mode, arm), phases in sorted(groups.items()):
        cls, fpi, relation, stmt = Counter(), Counter(), Counter(), Counter()
        total_wal = receipts = desk = 0
        total_s = 0
        desk_ms, sender_ms, sender_queue = [], [], []
        for p in phases:
            assert p['accepted'] == sum(len(x) for x in p['sender'].values())
            assert len(p['desk']) == (0 if mode == 'sender_only' else 2)
            assert len(p['sender']) == (0 if mode == 'desk_only' else 2)
            total_wal += p['wal']
            receipts += p['accepted']
            desk += sum(len(x) for x in p['desk'].values())
            total_s += p['elapsed_ms']/1000
            for v in p['desk'].values():
                for due, begin, latency in v:
                    assert begin+0.5 >= due and latency>0
                    if mode == 'mixed':
                        assert all(any(t < begin+latency and t+d > begin for t,d in src) for src in p['sender'].values())
                    desk_ms.append(latency)
            for v in p['sender'].values():
                for i,(t,d) in enumerate(v):
                    assert t>=0 and d>0
                    sender_ms.append(d)
                    if mode == 'mixed_paced':
                        sender_queue.append(max(0, t - 1000*(.5+i)/25))
            physical = 0
            for mgr,kind,records,size,images,combined in p['physical_wal_classes']:
                assert size+images == combined and records>0
                cls[mgr+'/'+kind] += combined
                fpi[mgr+'/'+kind] += images
                physical += combined
            assert p['wal'] >= physical > 0
            for name,mgr,kind,blocks,images in p['wal_blocks']:
                if images:
                    relation[name] += images
            for name,values in p['statement_counters'].items():
                stmt[name] += values[-1]
        cells.append({'conditioning':conditioning,'mode':mode,'arm':arm,'phases':len(phases),'desk':desk,
            'accepted':receipts, 'seconds':round(total_s,3),'accepted_per_s':round(receipts/total_s,2),
            'desk_p50_ms':percentile(desk_ms,.5),'sender_p50_ms':percentile(sender_ms,.5),
            'paced_sender_offer_delay_max_ms':round(max(sender_queue),3) if sender_queue else None,
            'wal_bytes':total_wal,'wal_bytes_per_receipt':round(total_wal/receipts,2) if receipts else None,
            'fpi_bytes':sum(fpi.values()),'wal_record_bytes':sum(cls.values()),
            'physical_record_bytes':dict(cls.most_common()),'fpi_bytes_by_relation':dict(relation.most_common()),
            'statement_wal_bytes':dict(stmt.most_common())})
    return {'product':report['product'],'harness':report['harness'],'postgres':report['postgres'],
            'rows':report['rows'],'config':report['postgres_settings'],'cells':cells}


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('report',type=Path)
    args=parser.parse_args()
    opener=gzip.open if args.report.suffix == '.gz' else open
    with opener(args.report, 'rt') as f:
        print(json.dumps(summarize(json.load(f)),indent=2))
