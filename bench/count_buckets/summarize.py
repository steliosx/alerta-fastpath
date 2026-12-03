"""Summarize paired observed counts, latencies, WAL and wait samples."""
import gzip
import json
import math
from pathlib import Path
import statistics
import sys


def p(values, fraction):
    return sorted(values)[math.ceil(len(values)*fraction)-1]


def mid(values):
    return statistics.median(values)


def report(data):
    for n in (0,1,16):
        rows=[r for r in data['cases'] if r['shards']==n]
        print('shards',n,'backfill [ms/WAL/bytes]',[(round(r['setup']['ms']),r['setup']['wal_bytes'],r['setup']['storage_bytes']) for r in rows])
        for role in ('admin','east','both','missing'):
            solo=[v for r in rows for v in r['standalone_http_ms'][role]]
            mixed=[v for r in rows for v in r['mixed']['read_ms'][role]]
            print(role,'alone p50/p95',round(p(solo,.5),2),round(p(solo,.95),2),'mixed n/p50/p95',len(mixed),round(p(mixed,.5),2),round(p(mixed,.95),2))
        for mode in ('mixed','hot_counters'):
            cells=[r[mode] for r in rows]
            print(mode, 'commits',[sum(map(len,s['mutations_ms']))+s['committed_receipts'] for s in cells],
                  'WAL heights',[s['wal_bytes'] for s in cells], 'lock fractions',[
                      round(s['monitor']['samples_with_lock']/s['monitor']['samples'],3) for s in cells],
                  'duration ms',[s['elapsed_ms'] for s in cells],
                  'SQL txn pooled p95',p([v for s in cells for lane in s['mutations_ms'] for v in lane],.95))
            if mode=='mixed':
                print('Received/s',[round(1000*s['committed_receipts']/s['sender_wall_ms'],1) for s in cells],
                      'sender p95',p([v for s in cells for lane in s['http_senders_ms'] for v in lane],.95))
        if 'steady_duplicates' in rows[0]:
            print('Pure duplicates accepted/s',[round(s['steady_duplicates']['accepted']*1000/s['steady_duplicates']['elapsed_ms'],1) for s in rows],
                  'WAL/receipt',[round(s['steady_duplicates']['wal_bytes']/s['steady_duplicates']['accepted'],1) for s in rows],
                  'pooled p95',p([v for s in rows for lane in s['steady_duplicates']['sender_ms'] for v in lane],.95))
        if rows[0].get('scan_placebo'):
            print('Plain group scan control [ms/WAL]',[(round(s['scan_placebo']['ms']),s['scan_placebo']['wal_bytes']) for s in rows])
        print()


if __name__=='__main__':
    path=Path(sys.argv[1])
    with (gzip.open(path,'rt') if path.suffix=='.gz' else path.open()) as evidence:
        report(json.load(evidence))
