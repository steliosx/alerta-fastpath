"""Evaluate per-lane deadline attainment from the original offer-numbered samples."""
import argparse
from collections import defaultdict
import gzip
import hashlib
import json
from pathlib import Path

LANES = ('east_queue','west_queue','east_detail','ack_readback','sender_0','sender_1','sender_2','sender_3')
RATES = {'stock_index': (16,32,48,64,80,96,128), 'fastpath_native':(64,96,128,160,192,256,320)}
BUDGETS = ((1,8),(2,4),(4,2))
DEADLINES = (50,100,250,500)
DRIVER = '9ced3e8e8b70c3885f5e5680f189a2a33ccc27dc'
STOCK = 'ed6795f5515b4aee264535214e05400fa332f0e1'
FASTPATH = '51730b84031ffa70b50823f72899da8632665638'


def read_evidence(path):
    raw = path.read_bytes()
    data = json.loads(gzip.decompress(raw))
    assert (data['driver'],data['stock'],data['fastpath']) == (DRIVER,STOCK,FASTPATH)
    assert tuple(data['lanes']) == LANES and tuple(data['rates']) == tuple(RATES)
    assert data['system']['affinity_cpus'] == 4
    smoke = data['rows'] == 1000
    assert data['rows'] == (1000 if smoke else 100000)
    assert data['seconds'] == (4 if smoke else 25)
    sequence = []
    for index in range(1 if smoke else 7):
        for offset in range(3):
            shape = BUDGETS[(index+offset) % 3]
            for arm in RATES:
                sequence.append((arm,*shape,32 if smoke else RATES[arm][index]))
    assert data['order'] in ('forward','reverse')
    if data['order'] == 'reverse':
        sequence.reverse()
    for rep, (phase,identity) in enumerate(zip(data['results'],sequence,strict=True)):
        assert (phase['arm'],phase['workers'],phase['threads'],phase['operations_per_second_offered']) == identity
        assert phase['repetition'] == rep and phase['foreign_control_http'] == 404
        assert phase['observed']['wal_bytes'] > 0 and phase['observed']['worker_cpu_s'] > 0
        assert set(phase['lanes']) == set(LANES)
        for i, name in enumerate(LANES):
            lane = phase['lanes'][name]
            offers = len(range(i,identity[3]*data['seconds'],len(LANES)))
            slots = [x[0] for x in lane['samples']]
            assert slots == sorted(set(slots)) and all(0<=slot<offers for slot in slots)
            assert (lane['offered'],lane['completed'],lane['missed']) == (offers,len(slots),offers-len(slots))
            assert all(s > 0 and e >= s for _,e,s in lane['samples'])
            for ms in DEADLINES:
                count = sum(elapsed<=ms for _,elapsed,_ in lane['samples'])
                assert count == phase['within_deadline'][str(ms)][name]
        assert phase['verified_ack_histories'] == phase['lanes']['ack_readback']['completed']
        assert phase['verified_sender_receipts'] == sum(phase['lanes'][name]['completed'] for name in LANES[4:])
    print(f"{data['order']} {data['rows']} rows, {len(sequence)} phases, file SHA-256 {hashlib.sha256(raw).hexdigest()}")
    return data


def compare(docs, deadline, fraction):
    assert {d['order'] for d in docs} == {'forward','reverse'} and len(docs)==2
    assert all(d['rows']==100000 for d in docs)
    assert docs[0]['wheels']==docs[1]['wheels']
    groups = defaultdict(list)
    for doc in docs:
        for phase in doc['results']:
            lanes = phase['lanes']
            rates = [(sum(ms<=deadline for _,ms,_ in lane['samples'])/lane['offered'], name) for name,lane in lanes.items()]
            share, worst = min(rates)
            groups[phase['arm'],phase['workers'],phase['threads'],phase['operations_per_second_offered']].append((share,worst,doc['order']))
    result = {}
    for arm, rates in RATES.items():
        for workers, threads in BUDGETS:
            passing = []
            limiting = []
            for rate in rates:
                repeats = groups[arm,workers,threads,rate]
                assert len(repeats) == 2
                share, lane, order = min(repeats)
                if share >= fraction:
                    passing.append(rate)
                else:
                    limiting.append((rate,lane,round(100*share,2),order))
            result[arm,workers,threads] = (passing,limiting)
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('files',nargs='+',type=Path)
    parser.add_argument('--deadline-ms',type=float,default=100)
    parser.add_argument('--percentage',type=float,default=99)
    args = parser.parse_args()
    if args.deadline_ms<=0 or not 0 < args.percentage <= 100:
        parser.error('Choose a positive deadline and a percentage in (0,100].')
    full = [d for d in (read_evidence(p) for p in args.files) if d['rows']==100000]
    for (arm,workers,threads), (passing,limiting) in compare(full,args.deadline_ms,args.percentage/100).items():
        print(arm,f'{workers}×{threads}',f'passing rates: {passing}; first miss: {limiting[:1]}')
