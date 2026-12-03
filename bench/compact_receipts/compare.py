"""Recompute matched percentile, body size and sequential throughput from raw samples."""

from collections import defaultdict
import json
from math import ceil
from pathlib import Path
from statistics import median
import sys


def check(value, why):
    if not value:
        raise ValueError(why)


def summarize(before, after):
    check(before['arm']=='control' and after['arm']=='candidate', 'incorrect arm order')
    for key in ('postgres','gunicorn','n','rtt_ms','downstream_kib_s','confirmed_tls'):
        check(before[key]==after[key], f'fixed setting or TLS count differs for {key}')
    result={}
    for arm in (before,after):
        check(len(arm['samples'])==48,'expected two preference orders at each receiver, depth and link')
        buckets=defaultdict(list)
        all_receipts=[]
        for entry in arm['samples']:
            n=arm['n']
            check(entry['audit_count']==entry['stored_duplicates']==n==len(entry['tls_receipts'])
                  and len(entry['latency_ms'])==len(entry['body_bytes'])==n, 'count mismatch')
            check(entry['foreign_identical'] and entry['last_receipt']==entry['tls_receipts'][-1], 'receipt/tenant mismatch')
            all_receipts.extend(entry['tls_receipts'])
            buckets[(entry['route'],entry['depth'],entry['link'],entry['preference'])].append(entry)
        check(len(set(all_receipts))==len(all_receipts),'repeated TLS receipt')
        table={}
        for key,groups in sorted(buckets.items()):
            check({e['repeat'] for e in groups}=={0,1} and len({e['history_sha256'] for e in groups})==1,
                  'history or order differs')
            lat=sorted(v for g in groups for v in g['latency_ms'])
            body=[v for g in groups for v in g['body_bytes']]
            rates=[g['sequential_http_per_second'] for g in groups]
            table['/'.join(map(str,key))]=dict(n=len(body),encoding=groups[0]['encoding'],median_body_bytes=median(body),
                median_ms=round(median(lat),3),p95_ms=lat[ceil(len(lat)*.95)-1],
                sequential_per_second=[min(rates),max(rates)])
        result[arm['arm']]=table
    check(set(result['control'])==set(result['candidate']), 'unpaired series')
    for key,stats in result['candidate'].items():
        if key.endswith('/minimal'):
            comparable=key[:-len('minimal')]+'default'
            check(stats['median_body_bytes'] < result['candidate'][comparable]['median_body_bytes']
                  and stats['median_body_bytes'] < result['control'][key]['median_body_bytes'],
                  'missing representation reduction')
    check([e for e in before['edges'] if e['name']!='quoted-minimal']==
          [e for e in after['edges'] if e['name']!='quoted-minimal'], 'edge-case response differences')
    return dict(verdict='PASS',sources=[before['source'],after['source']],configured_downstream_kib_s=before['downstream_kib_s'],
                measured_responses_per_arm=sum(g['n'] for g in result['control'].values()),table=result)


if __name__=='__main__':
    print(json.dumps(summarize(*(json.loads(Path(p).read_text()) for p in sys.argv[1:])),indent=2))
