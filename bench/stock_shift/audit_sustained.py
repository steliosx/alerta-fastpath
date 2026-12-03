"""Verify and summarize the saved raw order directories without a running application or database."""
import argparse
from collections import Counter
import gzip
from hashlib import md5, sha256
import json
from math import ceil
from pathlib import Path
from uuid import NAMESPACE_DNS, UUID, uuid5

LANES=('east_queue','west_queue','east_detail','ack_readback','sender_0','sender_1','sender_2','sender_3')


def percentiles(samples):
    ordered=sorted(samples)
    return {k:round(ordered[ceil(len(ordered)*f)-1],3) for k,f in (('p50',.5),('p95',.95),('p99',.99))} if ordered else {}


def fixture_id(i):
    return str(UUID(md5(f'pool-{i}'.encode(),usedforsecurity=False).hexdigest()))


def receiver_id(label):
    return str(uuid5(NAMESPACE_DNS,'synthetic.fastpath.invalid/'+label))


def validate(profile, full, output):
    raw_file=output/profile['raw_name']
    assert raw_file.stat().st_size==profile['raw_bytes']
    assert sha256(raw_file.read_bytes()).hexdigest()==profile['raw_sha256']
    with gzip.open(raw_file,'rt') as f:
        data=json.load(f)
    rate,seconds=full['rate'],full['seconds']
    per_lane=rate*seconds//len(LANES)
    assert data['arm']==profile['arm'] and data['foreign_control_http']==404
    assert data['seconds_observed']>=seconds-1 and len(data['observed']['pg_samples'])>3
    expected_counts=Counter()
    windows=profile['windows']
    assert [(w['begin_s'],w['end_s']) for w in windows]==[(start,min(start+full['window_seconds'],seconds)) for start in range(0,seconds,full['window_seconds'])]
    for i,lane in enumerate(LANES):
        raw=data['lanes'][lane]
        assert profile['lane_totals'][lane]=={k:v for k,v in raw.items() if k!='samples'}
        assert raw['offered']==per_lane and raw['completed']==len(raw['samples']) and raw['missed']==per_lane-raw['completed']
        slots=[r[0] for r in raw['samples']]
        assert all(0<=slot<per_lane for slot in slots) and slots==sorted(set(slots))
        expected_counts[lane]=len(slots)
        assert all(r[1]>=r[2]>=0 for r in raw['samples'])
        for w in windows:
            begin,end=w['begin_s']*rate,w['end_s']*rate
            parts=[r for r in raw['samples'] if begin<=r[0]*len(LANES)+i<end]
            got=w['lanes'][lane]
            offered=sum(begin<=slot*len(LANES)+i<end for slot in range(per_lane))
            assert (got['offered'],got['completed'],got['missed'])==(offered,len(parts),offered-len(parts))
            assert got['offer_to_result_ms']==percentiles([r[1] for r in parts]) and got['service_ms']==percentiles([r[2] for r in parts])
    reconcile=data['observed']['reconciliation']
    assert profile['reconciliation']==reconcile and profile['count_signatures']==data['observed']['count_signatures']
    assert len(reconcile['sender_rows'])==4 and len(reconcile['read_targets']['east'])==len(reconcile['read_targets']['west'])==10
    for row,lane in zip(reconcile['sender_rows'],LANES[4:]):
        last_slot=data['lanes'][lane]['samples'][-1][0]
        key=f'{lane}-0-{rate}'
        assert row.split('|')==['shift-load-'+lane,receiver_id('parent-'+key),str(expected_counts[lane]),receiver_id(f'{key}-{last_slot}')]
    assert profile['verified_sender_receipts']==sum(expected_counts['sender_'+str(i)] for i in range(4))
    assert expected_counts['ack_readback']==profile['verified_ack_histories']==reconcile['ack_target_count']
    targets=sorted(fixture_id(i) for i in range(4,full['rows']+1,4))
    ack_lines=sorted(targets[sample[0]]+'|1' for sample in data['lanes']['ack_readback']['samples'])
    assert sha256('\n'.join(ack_lines).encode()).hexdigest()==reconcile['ack_fingerprint']
    for tenant,logical_ids in (('east',range(full['rows']-1,0,-2)),('west',range(full['rows']-2,0,-4))):
        assert reconcile['read_targets'][tenant]==[fixture_id(i) for i in logical_ids[:10]]
    observed=profile['count_signatures']
    assert set(r['signature'] for r in observed)==({'stock_severity','stock_status'} if profile['arm']=='stock_pgb' else {'paired'})
    assert all(r['calls']==expected_counts['east_queue']+expected_counts['west_queue'] for r in observed)
    scans=data['observed']['pg_samples']
    assert all(scans[j]['seconds']>scans[j-1]['seconds'] for j in range(1,len(scans)))
    assert not any(r['client']>8 for r in scans) and profile['resources']['client_peak']==max(r['client'] for r in scans)
    assert all(scans[-1][k]>=scans[0][k] for k in ('sessions','wal_lsn_bytes','checkpoints_timed','checkpoints_req','worker_cpu_seconds','autovacuum_count'))
    groups={label:[r for lane in lanes for r in data['lanes'][lane]['samples']] for label,lanes in (
        ('all',LANES),('list',LANES[:2]),('detail',LANES[2:3]),('ack',LANES[3:4]),('sender',LANES[4:]))}
    return {label:{'completed':len(items),'offer_ms':percentiles([r[1] for r in items]),'service_ms':percentiles([r[2] for r in items])} for label,items in groups.items()}


def audit(output):
    raw=json.loads((output/'summary.json').read_text())
    assert raw['stock']=='ed6795f5515b4aee264535214e05400fa332f0e1'
    assert raw['fastpath']=='51730b84031ffa70b50823f72899da8632665638'
    assert raw['workers']*raw['threads']==raw['db_application_slots']==8
    assert raw['settings']['checkpoint_timeout']=='300s'
    assert raw['settings']['full_page_writes']==raw['settings']['fsync']==raw['settings']['autovacuum']=='on'
    assert [r['arm'] for r in raw['results']]==(['stock_pgb','fastpath_native'] if raw['order']=='stock-first' else ['fastpath_native','stock_pgb'])
    return {p['arm']:validate(p,raw,output) for p in raw['results']}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('order_directory',type=Path)
    print(json.dumps(audit(parser.parse_args().order_directory),indent=2))
