"""Validate installed wheel, both query paths and all carried receipt IDs offline."""
from collections import Counter, defaultdict
import gzip
from itertools import product
import json
from pathlib import Path


SOURCE = 'bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c'
WHEEL = '3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef'
EXPECTED = [('0-updated','a',3),('1-carried','b',3),('1-updated','b',5),
            ('1-missing-index','b',5),('1-rebuilt','b',5),('2-carried','a',5),('2-updated','a',7)]
SITES = ('a','b')
TENANTS = ('east','west')


def audit(result):
    assert result['source']==SOURCE and result['wheel']==WHEEL and result['installed_files']>100
    assert result['postgres'].startswith('16.16') and result['calibration']['remote']>45
    assert result['pool'] in ('native','pgbouncer') and len(result['harness'])==40
    receipts = result['receipts']
    for tenant in TENANTS:
        row = receipts[tenant]
        assert len(set(row['receipts']))==len(row['receipts'])==7 and row['parent']==row['receipts'][0]
        assert row['text']=='phase-receipt-6-'+tenant
    assert set(receipts['east']['receipts']).isdisjoint(receipts['west']['receipts'])
    assert [b['label'] for b in result['blocks']] == [expected[0] for expected in EXPECTED]
    counters=Counter()
    hashes={}
    for b, (label, writer, n) in zip(result['blocks'], EXPECTED):
        assert b['writer']==writer and b['indexes']==(label!='1-missing-index')
        if label.endswith('-updated'):
            assert b['fence']
        for tenant in TENANTS:
            truth=b['truth'][tenant]
            assert len(set(truth['ids']))==10 and truth['texts'][0]=='phase-receipt-'+str(n-1)+'-'+tenant
            assert sum(truth['status'].values())==sum(truth['severity'].values())==truth['total']
        assert sum(t['total'] for t in b['truth'].values())==3002
        counts=Counter()
        digests=defaultdict(set)
        for r in b['samples']:
            tenant=r['tenant']
            own=receipts[tenant]
            other=receipts['west' if tenant=='east' else 'east']
            kind=r['kind']
            ident=r['path'].split('/')[-1]
            if kind=='page':
                assert r['path'].endswith('to-date=2100-01-01T00:00:00.000Z')
            elif kind=='latest':
                assert ident==own['receipts'][n-1]
            elif kind=='canonical':
                assert ident==own['parent']
            elif kind=='foreign':
                assert ident==other['receipts'][n-1]
            else:
                assert kind=='stale' and ident in own['receipts'][1:n-1]
            assert r['status']==(404 if kind in ('stale','foreign') else 200)
            site, slot=r['app'].split('-')
            assert r['site'] in SITES and slot in ('app1','app2')
            assert site==(writer if r['route']=='desk' else r['site'])
            assert r['route']=='desk' or r['route']==slot
            fast = slot=='app1'
            if kind=='page':
                method='one_page' if fast else 'counts,list'
            elif kind=='canonical':
                method=''
            elif not fast:
                method='ordinary'
            else:
                method='sparse' if b['indexes'] else 'sparse,ordinary'
            assert r['sql']==method
            assert len(r['digest'])==64
            digests[tenant,r['path']].add(r['digest'])
            counts[tenant,r['path'],r['site'],r['route']]+=1
            counters[kind]+=1
        assert len(digests)==2*(n+2) and all(len(d)==1 for d in digests.values())
        assert counts==Counter({(tenant,path,s,route):1 for tenant,path in digests for s,route in product(SITES,('desk','app1','app2'))})
        hashes[label]=digests
    assert hashes['1-updated']==hashes['1-missing-index']==hashes['1-rebuilt']
    assert counters==Counter(page=84,latest=84,foreign=84,canonical=84,stale=228)
    assert len(result['switches'])==2
    for s in result['switches']:
        probes=s['facts']['samples']
        assert sum(p['put_status']==200 for p in probes)==s['accepted']
        assert sum(p['confirmed'] for p in probes)==s['confirmed']
        assert set(s['facts']['first_confirmed_from_new_primary_ms'])==set(SITES)
    return counters


if __name__=='__main__':
    files=sorted((Path(__file__).parent/'results').glob('2026-12-03-installed-v2-ha-*.json.gz'))
    observed=set()
    for path in files:
        with gzip.open(path,'rt') as f:
            report=json.load(f)
        assert report['pool'] not in observed
        print(report['pool'], dict(audit(report)))
        observed.add(report['pool'])
    assert observed=={'native','pgbouncer'}
