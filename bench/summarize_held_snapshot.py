"""Check the snapshot experiment's workload, observed xmin, physical update totals and matched pairs."""
import argparse
from collections import Counter, defaultdict
import gzip
from itertools import product
import json
from pathlib import Path


def summarize(raw):
    large = raw['rows']==100000
    groups=defaultdict(list)
    for phase in raw['phases']:
        groups[phase['layout'],phase['span_ms'],phase['held']].append(phase)
    if large:
        assert set(groups)==set(product(('sample','packed100','packed70'),(40,200,800),(False,True)))
        assert all([p['rep'] for p in ps]==[0,1] for ps in groups.values())
    cells=[]
    for (layout,span,pinned),ps in sorted(groups.items()):
        ages=[]; free={}; per=[]; probes=0
        seconds=0; sender_offers=0; desk_offers=0; max_delay=0
        for p in ps:
            count = 100*(2 if large else 1)
            assert p['accepted']==count
            assert sum(len(r) for r in p['desk'].values())==(8 if large else 4)
            assert all(len(v)==count//2 for v in p['sender'].values())
            assert len(p['snapshot_controls'])==(4 if large else 2)
            for x in p['snapshot_controls']:
                assert x['span_ms'] >= span-.75
                for state,present,age in x['xmin_probes']:
                    assert present == pinned and state==('idle in transaction' if pinned else 'idle')
                    assert (age is not None) == pinned
                    if pinned:
                        ages.append(age)
                    probes+=1
            for name,bid,item,nbytes,physical in p['sender_pages_before']:
                free.setdefault(name,[]).append(nbytes)
                assert physical>0
            seconds+=p['elapsed_ms']/1000; sender_offers+=p['accepted']; desk_offers+=sum(map(len,p['desk'].values()))
            max_delay=max([max_delay]+[t-1000*(i+.5)/25 for stamps in p['sender'].values() for i,(t,d) in enumerate(stamps)])
            rec=Counter({k:n for k,n,_ in p['alerts_update_records']})
            assert sum(rec.values())==count
            image=sum(b or 0 for rel,rm,kind,n,b in p['wal_blocks'] if rel=='alerts')
            per.append({'rep':p['rep'],'accepted':count,'hot':rec['HOT_UPDATE'],'ordinary':count-rec['HOT_UPDATE'],
                        'alert_fpi_bytes':image,'wal_bytes':p['wal']})
        cells.append({'layout':layout,'span_ms':span,'held':pinned,'sender_offers_and_accepts':sender_offers,
            'checked_desk_offers':desk_offers,'actual_seconds':round(seconds,3),'observer_samples':probes,
            'held_xmin_age_range':[min(ages),max(ages)] if ages else None,'initial_free_bytes':free,
            'max_sender_offer_delay_ms':round(max_delay,3),'hot':sum(p['hot'] for p in per),
            'ordinary':sum(p['ordinary'] for p in per),'alert_fpi_bytes':sum(p['alert_fpi_bytes'] for p in per),
            'wal_bytes_per_receipt':round(sum(p['wal_bytes'] for p in per)/sender_offers,2),'phases':per})
    return {'product':raw['product'],'harness':raw['harness'],'wheel_sha256':raw['wheel_sha256'],
            'rows':raw['rows'],'postgres':raw['postgres'],'cells':cells}


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('report',type=Path)
    args=parser.parse_args()
    with (gzip.open if args.report.suffix=='.gz' else open)(args.report,'rt') as f:
        print(json.dumps(summarize(json.load(f)),indent=2))
