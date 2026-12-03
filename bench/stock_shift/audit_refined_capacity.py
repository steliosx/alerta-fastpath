"""Recompute the fine-grid SLO directly from every original offer-numbered sample."""
import argparse
from collections import Counter, defaultdict
from decimal import Decimal
from datetime import datetime
from fractions import Fraction
import gzip
from hashlib import md5, sha256
import json
from pathlib import Path
from uuid import NAMESPACE_DNS, UUID, uuid5

DRIVER = '8db47bae7e80dde5663df33650bbef9072d99f75'
PRODUCTS = {'stock': 'ed6795f5515b4aee264535214e05400fa332f0e1',
            'fastpath': '51730b84031ffa70b50823f72899da8632665638'}
WHEELS = {'stock': '0b861204aa7d39d1db2d2f12397c3fbf52bb07e76b5b6596c767126a31eed2d6',
          'fastpath': '7425846a9bef555cf506d7b53f5d853ac88c317a323ce2ef346d67d87c7dabe1'}
LANES = ('east_queue','west_queue','east_detail','ack_readback','sender_0','sender_1','sender_2','sender_3')
RATES = {'stock_index': [24,32,36,40,44,48,56], 'fastpath_native': [192,224,240,256,272,288,320]}
DEADLINES = (50,100,250,500)
LOW_DRIVER = '7583a515e034e7727d5aea591d49c43c13bb0ba8'
LOW_RATES = {'stock_index': [8,12,16,20,24], 'fastpath_native': [32,48,64,96,128]}
STUDIES = {DRIVER: (RATES,60), LOW_DRIVER: (LOW_RATES,120)}


def micros(value):
    microseconds = value * 1000
    assert int(microseconds) == microseconds
    return int(microseconds)


def nearest_ranks(values):
    ordered = sorted(values)
    return {f'p{p}': ordered[(len(ordered)*p+99)//100 - 1] for p in (50,95,99)} if ordered else {}


def schedule(smoke, first_order, grids=RATES):
    """The two jobs start in opposite orders and swap for the second full cycle."""
    assert first_order in ('forward','reverse')
    grid = [(arm,32 if smoke else rates[i]) for i in range(1 if smoke else len(grids['stock_index'])) for arm,rates in grids.items()]
    if first_order == 'reverse':
        grid.reverse()
    first = [(arm,rate,1,first_order) for arm,rate in grid]
    second_order = 'reverse' if first_order=='forward' else 'forward'
    return first if smoke else first+[(arm,rate,2,second_order) for arm,rate in reversed(grid)]


def verify_lane(lane, index, rate, seconds):
    """Slots form a distinct subsequence of the exact scheduled offers; use integer microseconds."""
    offered = len(range(index,rate*seconds,len(LANES)))
    samples = lane['samples']
    assert lane['offered']==offered and lane['completed']==len(samples) and lane['missed']==offered-len(samples)
    assert all(len(row)==3 for row in samples)
    slots = [row[0] for row in samples]
    assert slots==sorted(set(slots)) and all(type(slot) is int and 0<=slot<offered for slot in slots)
    total_us, service_us = [], []
    previous = None
    for slot,elapsed,service in samples:
        total, work = micros(elapsed), micros(service)
        assert total >= work > 0
        # Calibrated wall-clock quantities are rounded to 1 us in the export.
        # Admission had to begin before this lane's next offer; it could not
        # begin before the preceding admitted operation completed.
        assert (total-work-1)*rate <= len(LANES)*1_000_000
        if previous is not None:
            old_slot,old_end = previous
            assert ((slot-old_slot)*len(LANES)*1_000_000 + (total-work-old_end+2)*rate)>=0
        previous = slot,total
        total_us.append(total)
        service_us.append(work)
    for name,values in (('offer_to_result_ms',total_us),('service_ms',service_us)):
        assert {k:micros(v) for k,v in lane[name].items()} == nearest_ranks(values)
    return {ms:sum(t<=ms*1000 for t in total_us) for ms in DEADLINES}


def mutation_fingerprint(phase, targets):
    """Rebuild expected synthetic IDs from slots independently of the runner's live SQL checks."""
    repetitions = phase['repetition']
    rate = phase['operations_per_second_offered']
    acknowledgements = [targets[slot] for slot,_,_ in phase['lanes']['ack_readback']['samples']]
    assert len(set(acknowledgements)) == phase['verified_ack_histories']
    digest = sha256()
    for ident in acknowledgements:
        digest.update(ident.encode('ascii'))
    receipts = set()
    for name in LANES[4:]:
        phase_key = f'{name}-{repetitions}-{rate}'
        parent = str(uuid5(NAMESPACE_DNS, 'synthetic.fastpath.invalid/parent-'+phase_key))
        digest.update(parent.encode('ascii'))
        for slot,_,_ in phase['lanes'][name]['samples']:
            receipt = str(uuid5(NAMESPACE_DNS,f'synthetic.fastpath.invalid/{phase_key}-{slot}'))
            assert receipt != parent and receipt not in receipts
            receipts.add(receipt)
            digest.update(receipt.encode('ascii'))
    assert receipts.isdisjoint(acknowledgements) and len(receipts)==phase['verified_sender_receipts']
    return digest.digest()


def verify_probe_cycles(data, smoke):
    assert len(data['cycles']) == (1 if smoke else 2)
    assert data['pg_filesystem'] not in ('ramfs','tmpfs','')
    observations = []
    for number, cycle in enumerate(data['cycles'], start=1):
        assert cycle['number'] == number
        begin, end = (cycle['host_'+edge] for edge in ('before','after'))
        span = (datetime.fromisoformat(end['utc'])-datetime.fromisoformat(begin['utc'])).total_seconds()
        phases_in_cycle = len(data['results'])//len(data['cycles'])
        assert span >= phases_in_cycle*data['seconds']-2
        assert begin['cpu_models'] and begin['cpu_models'] == end['cpu_models']
        assert begin['affinity_cpus'] == end['affinity_cpus'] == 4
        assert begin['kernel'] == end['kernel'] and begin['jiffies_per_second'] == end['jiffies_per_second']
        pressure = {}
        for kind, start in begin['host_pressure_us'].items():
            finish = end['host_pressure_us'][kind]
            assert (start is None) == (finish is None)
            if start is not None:
                pressure[kind] = {name: finish[name]-value for name,value in start.items()}
                assert all(x>=0 for x in pressure[kind].values())
        levels = []
        for first,last in zip(begin['cgroup_levels_leaf_to_root'],end['cgroup_levels_leaf_to_root'],strict=True):
            limits = {k:v for k,v in first.items() if k.endswith('.max') or k=='cpuset.cpus.effective'}
            assert all(last[k] == v for k,v in limits.items())
            stats = first.get('cpu.stat',{})
            throttle_keys = ('nr_throttled','throttled_usec')
            changes = {k:last['cpu.stat'][k]-stats[k] for k in throttle_keys if k in stats}
            assert all(v>=0 for v in changes.values())
            levels.append({**limits,**changes})
        probe_summaries = {}
        settings = {}
        for edge in ('before','after'):
            probe = cycle['commit_'+edge]
            assert probe['persisted']==64 and len(probe['samples_us'])==64
            assert all(type(c) is int and type(t) is int and 0<c<=t for c,t in probe['samples_us'])
            expected = {key:nearest_ranks([pair[i] for pair in probe['samples_us']])
                        for i,key in enumerate(('commit_us','insert_and_commit_us'))}
            assert expected == probe['summary']
            assert all(probe['settings'][k]=='on' for k in ('fsync','synchronous_commit','full_page_writes'))
            assert not settings or settings == probe['settings']
            settings = probe['settings']
            probe_summaries[edge] = expected
        observations.append({'cycle':number,'models':begin['cpu_models'],'kernel':begin['kernel'],
                             'fs':data['pg_filesystem'],'seconds':round(span,3),'pressure_delta_us':pressure,
                             'cgroup_limits_and_throttling':levels,'pg_settings':settings,
                             'separate_transaction_probes':probe_summaries})
    return observations


def verify_file(path):
    packed = path.read_bytes()
    raw = gzip.decompress(packed)
    data = json.loads(raw,parse_float=Decimal)
    driver = data['driver']
    grids, full_seconds = STUDIES[driver]
    assert all(data[k]==v for k,v in PRODUCTS.items())
    assert {k:v['sha256'] for k,v in data['wheels'].items()}==WHEELS
    assert data['rates']==grids and tuple(data['lanes'])==LANES
    assert data['system']['affinity_cpus']==4
    smoke = data['rows']==1000
    seconds = data['seconds']
    assert (data['rows'],seconds) == ((1000,4) if smoke else (100000,full_seconds))
    runner = data['order']
    # The seed assigns every fourth MD5-based row to ops; SQL selects its ACK targets by id.
    targets = sorted(str(UUID(md5(f'pool-{i}'.encode(),usedforsecurity=False).hexdigest()))
                     for i in range(4,data['rows']+1,4))
    identity_hash = sha256()
    phases, totals = [],Counter()
    for index,(phase,expected) in enumerate(zip(data['results'],schedule(smoke,runner,grids),strict=True)):
        arm,rate,cycle,order=expected
        assert (phase['arm'],phase['operations_per_second_offered'],phase['cycle'])==(arm,rate,cycle)
        assert (phase['repetition'],phase['workers'],phase['threads'],phase['foreign_control_http'])==(index,2,4,404)
        assert set(phase['lanes'])==set(LANES)
        assert set(phase['within_deadline'])=={str(ms) for ms in DEADLINES}
        for counts in phase['within_deadline'].values():
            assert set(counts)==set(LANES)
        records = {}
        for i,name in enumerate(LANES):
            lane = phase['lanes'][name]
            within = verify_lane(lane,i,rate,seconds)
            assert all(within[ms]==phase['within_deadline'][str(ms)][name] for ms in DEADLINES)
            records[name]={'offered':lane['offered'],'completed':lane['completed'],'on_time':within}
        assert sum(r['offered'] for r in records.values()) == seconds*rate
        assert phase['verified_ack_histories']==records['ack_readback']['completed']
        assert phase['verified_sender_receipts']==sum(records[name]['completed'] for name in LANES[4:])
        identity_hash.update(mutation_fingerprint(phase,targets))
        observed = phase['observed']
        assert observed['worker_pss_kib']>0 and observed['worker_cpu_s']>0 and observed['wal_bytes']>0
        assert observed['pg_samples'] and all(0<=active<=sessions and parallel>=0 for sessions,active,parallel in observed['pg_samples'])
        totals.update(phases=1,offered=seconds*rate,completed=sum(r['completed'] for r in records.values()),
                      ack=phase['verified_ack_histories'],receipts=phase['verified_sender_receipts'])
        phases.append({'arm':arm,'rate':rate,'runner':runner,'order':order,'cycle':cycle,'lanes':records,
                       'pss_kib':observed['worker_pss_kib'],'wal_bytes':observed['wal_bytes']})
    totals['skipped']=totals['offered']-totals['completed']
    probes = verify_probe_cycles(data, smoke) if driver == LOW_DRIVER else []
    return {'driver':driver,'probes':probes,'file':path.name,'compressed_bytes':len(packed),'uncompressed_bytes':len(raw),'sha256':sha256(packed).hexdigest(),
            'raw_sha256':sha256(raw).hexdigest(),'expected_mutation_ids_sha256':identity_hash.hexdigest(),'smoke':smoke,'runner':runner,'totals':dict(totals),'phases':phases,
            'postgres':data['postgres']}


def score(phases, ms, percentage):
    outcomes = []
    for p in phases:
        worst = min(p['lanes'],key=lambda name:Fraction(p['lanes'][name]['on_time'][ms],p['lanes'][name]['offered']))
        lane = p['lanes'][worst]
        on_time,offered = lane['on_time'][ms],lane['offered']
        # Never declare a rounded percentage to be a pass.
        outcomes.append({'runner':p['runner'],'order':p['order'],'cycle':p['cycle'],'lane':worst,'on_time':on_time,
                         'offered':offered,'completed':lane['completed'],'skipped':offered-lane['completed'],
                         'late':lane['completed']-on_time,'passed':100*on_time>=percentage*offered})
    assert len(outcomes)==4 and {(r['runner'],r['order']) for r in outcomes}=={
        ('forward','forward'),('forward','reverse'),('reverse','forward'),('reverse','reverse')}
    worst=min(outcomes,key=lambda r:Fraction(r['on_time'],r['offered']))
    return {'passed':all(r['passed'] for r in outcomes), 'worst':worst,'repetitions':outcomes}


def frontier(rates, passed):
    first = next((rate for rate in rates if rate not in passed), None)
    contiguous = [rate for rate in passed if first is None or rate < first]
    return {'passed': passed, 'largest_contiguous_tested': max(contiguous, default=None),
            'first_miss': first,
            'passing_above_first_miss': [rate for rate in passed if first is not None and rate > first]}


def summarize(files, percentage=99):
    assert len(files)==4
    assert {(f['smoke'],f['runner']) for f in files}=={(s,o) for s in (False,True) for o in ('forward','reverse')}
    assert len({f['postgres'] for f in files}) == 1
    driver, = {f['driver'] for f in files}
    grids, _ = STUDIES[driver]
    totals = {}
    groups = defaultdict(list)
    for stem,smoke in (('full',False),('smoke',True)):
        counter=Counter()
        for f in files:
            if f['smoke']==smoke:
                counter.update(f['totals'])
                if not smoke:
                    for p in f['phases']:
                        groups[p['arm'],p['rate']].append(p)
        totals[stem]=dict(counter)
    panels={}
    for arm,rates in grids.items():
        panel={}
        for ms in DEADLINES:
            scores={rate:score(groups[arm,rate],ms,percentage) for rate in rates}
            passed = [rate for rate, test in scores.items() if test['passed']]
            per_runner = {}
            for runner in ('forward', 'reverse'):
                passed_on_vm = [rate for rate, test in scores.items()
                                if all(r['passed'] for r in test['repetitions'] if r['runner'] == runner)]
                per_runner[runner] = frontier(rates, passed_on_vm)
            panel[ms] = {**frontier(rates, passed), 'per_runner': per_runner, 'scores': scores}
        panels[arm]=panel
    return {'driver':driver,'threshold_percentage':percentage,'totals':totals,'panels':panels,
            'files':[{k:v for k,v in f.items() if k!='phases'} for f in files]}


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('files',type=Path,nargs=4)
    parser.add_argument('--percentage',type=int,default=99,choices=range(1,101),metavar='1..100')
    parser.add_argument('--json',action='store_true',help='Emit all rates, runner orders and threshold counts')
    args=parser.parse_args()
    if not __debug__:
        raise RuntimeError('The evidence auditor requires Python assertions')
    result=summarize([verify_file(p) for p in args.files],args.percentage)
    if args.json:
        print(json.dumps(result,sort_keys=True,indent=2))
    else:
        print('Totals',result['totals'])
        for arm,panel in result['panels'].items():
            for ms,row in panel.items():
                first=row['first_miss']
                worst=row['scores'][first]['worst'] if first else None
                print(arm,ms,'ms; passing rates',row['passed'],'; first miss',first,worst)
