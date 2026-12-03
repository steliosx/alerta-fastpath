"""Verify the retained cutoff controls and recompute paired parser and HTTP measurements."""
from collections import defaultdict
import gzip
from hashlib import md5, sha256
import json
import math
from pathlib import Path
from random import Random
from statistics import median
from uuid import UUID


RESULT = Path(__file__).resolve().parent / 'results/2026-12-03-timestamp-parse.json.gz'
BASE = '41e5fb6e1109ac88361d47e9c172af4875eaeeb1'
CANDIDATE = '759faaf4bbdb9424fe8397cf0be392907aae778c'


def require(ok, message):
    if not ok:
        raise ValueError(message)


def row_id(n):
    return str(UUID(bytes=md5(f'pool-{n}'.encode(), usedforsecurity=False).digest()))


def audit():
    compressed = RESULT.read_bytes()
    data = json.loads(gzip.decompress(compressed))
    require(data['sources'] == {'baseline': BASE, 'candidate': CANDIDATE} and
            data['driver'] == 'c06a1241ef309a14b07fc053e8e797dd0ca7bf18', 'exact sources')
    require(data['wheels'] == {
        'baseline': 'a676bb433b4457a6cbc59188743ff2b451abb158f4e2f2bbb7f8aa5c4f23e081',
        'candidate': 'daa23b46c4b6ce65f6ca4d91f96841d832d880b4bdb0c2bc97bb9a876bb288dc'}, 'wheel digests')
    print(f'{len(compressed)} bytes; SHA256 {sha256(compressed).hexdigest()}; {data["python"]}; {data["postgres"]}')
    fixed = [row_id(n) for n in (40,38,37,36,35,34,33,32,31,30)]
    current = [row_id(n) for n in (1000,998,997,996,995,994,993,992,991,990)]
    for key,ids,n in (('both',fixed,27),('fixed',fixed,39),('current',current,997)):
        t = data['targets'][key]
        require(t['ids']==ids and t['total']==sum(t['severity'].values())==sum(t['status'].values())==n,
                'independent PostgreSQL truth')
    control = data['controls']['baseline']
    require(control==data['controls']['candidate'] and len(control)==12, 'matching two-wheel HTTP controls')
    for route in ('full','queue'):
        for case in ('canonical','millis','legacy','whole_seconds','extra_fraction','omitted'):
            r = control[route+'/'+case]
            malformed = case in ('whole_seconds','extra_fraction')
            if malformed and route=='queue':
                require(r['http_status']==400 and 'Invalid queue cutoff' in r['error'], 'explicit queue rejection')
                continue
            fallback = malformed or case=='omitted'
            require(r['http_status']==200 and r['ids']==(current if fallback else fixed), 'exact public IDs')
            if route=='full':
                require(r['total']==(997 if fallback else 39), 'full time boundary')
            elif case!='omitted':
                require(r['as_of']=='2025-01-01T00:00:40.123000Z','exact normalized public cutoff')
    for case in ('canonical','legacy','invalid'):
        values = {}
        for name in ('baseline','candidate'):
            entries=[x for x in data['micro'] if (x['case'],x['parser'])==(case,name)]
            require({x['repeat'] for x in entries}==set(range(1,9)) and len(entries)==8,'micro sample coverage')
            require(all(x['calls']==(14400 if case=='canonical' else 4800) and x['ns_per_call']>0 for x in entries),
                    'micro input count')
            values[name]=median(x['ns_per_call'] for x in entries)
        print(f"{case:<10} {values['baseline']/1000:.3f} -> {values['candidate']/1000:.3f} microseconds per call")
    samples=defaultdict(dict)
    for block in data['blocks']:
        k=(block['route'],block['parser'])
        rep=block['repeat']
        vals=block['samples_ms']
        require(rep not in samples[k] and len(vals)==32 and all(math.isfinite(v) and v>0 for v in vals),'HTTP block')
        samples[k][rep]=vals
    require(len(samples)==4 and all(v.keys()==set(range(1,17)) for v in samples.values()),'HTTP block coverage')
    for route in ('full','queue'):
        old,new=(samples[route,k] for k in ('baseline','candidate'))
        delta=[median(new[i])-median(old[i]) for i in range(1,17)]
        rng=Random(1963)
        boot=sorted(median(rng.choices(delta,k=len(delta))) for _ in range(20000))
        pooled=[median(n for samples in product.values() for n in samples) for product in (old,new)]
        print(f'{route:<10} medians {pooled[0]:.4f} -> {pooled[1]:.4f} ms; paired block delta {median(delta):+.4f} ms; '
              f'descriptive block-bootstrap range [{boot[500]:+.4f},{boot[19500]:+.4f}]; '
              f'candidate quicker in {sum(d<0 for d in delta)}/16 blocks')


if __name__=='__main__':
    audit()
