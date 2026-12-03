"""Check a worker-budget result and combine raw receipts and latency samples across repetitions."""
import argparse
from collections import defaultdict
import gzip
import json
from math import ceil, isclose
from pathlib import Path
from statistics import mean
from uuid import NAMESPACE_DNS, uuid5


def fixture_id(label):
    return str(uuid5(NAMESPACE_DNS,'synthetic.fastpath.invalid/'+label))


def quantile(ordered,fraction):
    return ordered[ceil(len(ordered)*fraction)-1]


def summarize(data):
    groups=defaultdict(list)
    seen=set()
    repetitions=1 if data['rows']==1000 else 2
    if (data['clients'],data['http_slots'],data['native_total_slots'])!=(8,8,8):
        raise ValueError('Different client or slot budget')
    for r in data['runs']:
        key=(r['arm'],r['key_mode'],r['processes'])
        cell=(*key,r['repetition'])
        if cell in seen:
            raise ValueError('Duplicate cell')
        seen.add(cell)
        p=r['processes']
        if p*r['threads_per_worker']!=8 or len(r['clients'])!=8:
            raise ValueError('Worker/thread/client counts differ')
        for field in ('worker_cpu_seconds','pss_kib_per_worker_after'):
            if len(r[field])!=p or min(r[field])<=0:
                raise ValueError(f'Incomplete per-process evidence for {cell}: {field}')
        for i,c in enumerate(r['clients']):
            name='duplicate-capacity-'+str(i)
            count=len(c['latency_ms'])
            if (count<1 or min(c['latency_ms'])<0 or (c['resource'],c['id'],c['last_receive_id'])!=
                (name,fixture_id(name),fixture_id(f'{name}-{count}'))):
                raise ValueError(f'Stream receipt mismatch: {cell}/{i}')
        raw=sorted(v for c in r['clients'] for v in c['latency_ms'])
        if len(raw)!=r['accepted_and_reconciled'] or not isclose(r['writes_per_second'],len(raw)/r['elapsed_seconds'],abs_tol=.001):
            raise ValueError('Rate or reconciled count mismatch')
        for n in (50,95,99):
            if r['latency_ms'][f'p{n}']!=quantile(raw,n/100):
                raise ValueError('Raw latency quantiles differ from hosted result')
        groups[key].append(r)
    expected={(arm,keys,p,rep) for arm in ('stock','fastpath_native') for keys in ('individual','shared')
              for p in (1,2,4,8) for rep in range(1,repetitions+1)}
    if seen!=expected:
        raise ValueError('Incomplete benchmark matrix')
    result=[]
    for (arm,mode,p),repeat in sorted(groups.items()):
        raw=sorted(t for r in repeat for c in r['clients'] for t in c['latency_ms'])
        elapsed=sum(r['elapsed_seconds'] for r in repeat)
        cpu=sum(sum(r['worker_cpu_seconds']) for r in repeat)
        result.append(dict(arm=arm,keys=mode,processes=p,threads=8//p,accepted=len(raw),
            per_second=round(len(raw)/elapsed,1),p95_ms=round(quantile(raw,.95),1),p99_ms=round(quantile(raw,.99),1),
            worker_cpu_cores=round(cpu/elapsed,2),cpu_ms_per_receipt=round(1000*cpu/len(raw),2),
            worker_pss_mib=round(mean(sum(r['pss_kib_per_worker_after'])/1024 for r in repeat),1)))
    return result


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw',type=Path)
    args=parser.parse_args()
    with gzip.open(args.raw,'rt') as f:
        print(json.dumps(summarize(json.load(f)),indent=2))
