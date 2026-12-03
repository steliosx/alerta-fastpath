"""Independently reconcile every offered refresh and its PostgreSQL work from two cadence jobs."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta
import gzip
from hashlib import md5, sha256
from itertools import islice
import json
from math import ceil
from pathlib import Path
from statistics import median
from uuid import UUID

OFFSETS = [0, 4, 11, 19, 32, 43, 57, 73]
RATES = (32, 96)
MODES = ('full', 'eighth', 'each', 'rows')
SOURCE = 'bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c'
WHEEL = '3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef'


def check(condition, label):
    if not condition:
        raise ValueError(label)


def row_id(n):
    return str(UUID(md5(f'pool-{n}'.encode(), usedforsecurity=False).hexdigest()))


def physical(role, cut, count=10):
    top = {'full': 1000000, 'earlier': 999950}[cut]
    match = (lambda n: n%100 < 60) if role=='large' else (lambda n: n%100 == 98)
    return [n for n in islice((i for i in range(top,0,-1) if match(i)), count)]


def seed_evidence(seed):
    check(seed['schema'] == dict(id='text', severity='text', status='text', customer='text',
                                 last_receive_time='timestamp without time zone'), 'seed column types')
    check(seed['distributions'] == [['large','critical','open',10000],['large','normal','open',590000],
                                    ['other','normal','open',390000],['quiet','normal','open',10000]], 'million seed rows')
    for role in ('quiet','large'):
        ids = [row_id(n) for n in physical(role,'full',100)]
        check(sha256('\n'.join(ids).encode()).hexdigest()==seed['top_ids_sha256'][role],(role,'top hundred fixture IDs'))


def response_oracles():
    prior = Path(__file__).resolve().parent / 'results' / '2026-12-03-concurrent-full-pages.json.gz'
    check(sha256(prior.read_bytes()).hexdigest()=='3bc39d308eee4e99d9bf08f70aae0c338500c36835c004a4515cb5474a07b514',
          'prior one-million-row complete HTTP reference')
    with gzip.open(prior, 'rt') as f:
        reference=json.load(f)['case_oracles']
    def iso(year,n):
        return (datetime(year,1,1)+timedelta(seconds=n)).isoformat(timespec='microseconds')+'Z'
    expected={}
    for role in ('large','quiet'):
        for cut in ('earlier','full'):
            key=role+'/'+cut
            projection=[]
            for n in physical(role,cut):
                projection.append(dict(id=row_id(n),resource='node-'+str(n),event='Capacity',environment='Production',
                    severity='normal' if n%100 else 'critical',status='open',service=['Monitoring'],customer=role,
                    duplicateCount=0,lastReceiveTime=iso(2020,n),updateTime=iso(2025,n)))
            total={'large/full':600000,'quiet/full':10000,'large/earlier':599990,'quiet/earlier':9999}[key]
            check(reference[key]['total']==total, (key, 'prior total'))
            expected[key]=dict(queue=sha256(json.dumps(projection, sort_keys=True).encode()).hexdigest(),
                               full=reference[key]['digest'],total=total)
    return expected


def stats(values):
    if not values:
        return None
    ordered=sorted(values)
    return dict(n=len(values), median=round(median(ordered),2),p95=round(ordered[ceil(.95*len(ordered))-1],2),
                maximum=round(ordered[-1],2))


def audit_cell(cell, oracles):
    mode, rate=cell['mode'],cell['rate']
    check(mode in MODES and rate in RATES, 'mode or offered rate')
    samples=cell['samples']
    check(len(samples)==192, '8 tabs x 24 waves')
    last={}
    roles=defaultdict(list)
    skipped=Counter()
    skipped_counts=Counter()
    requests=Counter()
    scheduled=Counter()
    for n,s in enumerate(samples):
        wave,tab=divmod(n,8)
        role='quiet' if tab%2 else 'large'
        due=round(wave*8000/rate + OFFSETS[tab],3)
        cut='earlier' if (wave//8+tab)%2==0 else 'full'
        count=mode in ('full','each') or (mode=='eighth' and (wave+tab)%8==0)
        check((s['tab'],s['wave'],s['role'])==(tab,wave,role) and s['cut']==cut and abs(s['offer_ms']-due)<.002,(n,'offer'))
        check(s['scheduled_count'] is count,(n,'count schedule'))
        scheduled[role]+=count
        if s['status']=='skipped_busy_tab':
            check(tab in last and last[tab]>=due-.2, (n, 'idle tab skipped'))
            check(all(k not in s for k in ('rows_ms','finish_ms','digest','bytes','row_bytes')), (n,'skip with response'))
            skipped[role]+=1
            skipped_counts[role]+=count
            continue
        check(s['status']=='ok' and s['counted'] is count, (n,'unexpected completion or count'))
        check(due-.2<=s['rows_ms']<=s['finish_ms']+.02, (n,'receipt times'))
        check(s['bytes']>=s['row_bytes']>0, (n,'byte accounting'))
        check(s['digest']==oracles[role+'/'+cut]['full' if mode=='full' else 'queue'], (n,'tenant payload'))
        if mode=='full':
            sizes={'quiet/full':8451, 'quiet/earlier':8448, 'large/full':8477, 'large/earlier':8473}
            check(s['rows_ms']==s['finish_ms'] and s['row_bytes']==sizes[role+'/'+cut],
                  (n,'single full response or expected size'))
        if mode=='full' or not count:
            check(s['bytes']==s['row_bytes'], (n,'unexpected second response'))
        else:
            tot=oracles[role+'/'+cut]['total']
            critical=10000 if cut=='full' else 9999
            severity={'normal':tot} if role=='quiet' else {'critical':critical,'normal':tot-critical}
            cutoff=('2027-01-01T00:00:00.000000Z' if cut=='full' else '2020-01-12T13:45:50.000000Z')
            doc=dict(asOf=cutoff,status='ok',total=tot,severityCounts=severity,statusCounts={'open':tot})
            check(s['bytes']-s['row_bytes']==len(json.dumps(doc).encode()), (n,'separate count response size'))
        last[tab]=s['finish_ms']
        roles[role].append(s)
        if mode=='full':
            requests['full']+=1
        else:
            requests['queue']+=1
            requests['counts']+=count
    required={k:n for k,n in requests.items() if n}
    check(cell['sql']=={k:required.get(k,0) for k in ('full','queue','counts')}, 'physical SQL dispatches')
    check(set(roles)=={'quiet','large'} and all(len(roles[r])+skipped[r]==96 for r in roles),'tenant denominators')
    if mode=='eighth':
        for role in roles:
            for cut in ('full','earlier'):
                check(any(s['scheduled_count'] and s['role']==role and s['cut']==cut for s in samples), 'scheduled cutoff coverage')
    return roles, skipped, skipped_counts, scheduled


def summarize_roles(roles, skipped, skipped_counts, scheduled):
    output={}
    for role,rows in roles.items():
        output[role]=dict(ok=len(rows),skipped=skipped[role],scheduled_counts=scheduled[role],
                          skipped_count_offers=skipped_counts[role],completed_counts=sum(s['counted'] for s in rows),
                          row_visible=stats([s['rows_ms']-s['offer_ms'] for s in rows]),
                          final=stats([s['finish_ms']-s['offer_ms'] for s in rows]),
                          count_after_rows=stats([s['finish_ms']-s['rows_ms'] for s in rows if s['counted']]),
                          row_bytes=sum(s['row_bytes'] for s in rows), response_bytes=sum(s['bytes'] for s in rows),
                          cut_counts=dict(Counter(s['cut'] for s in rows if s['counted'])))
    return output


def audit_run(data,oracles):
    check(data['order'] in ('forward','reverse') and data['source']==SOURCE and data['wheel']==WHEEL
          and data['fixture']=='bd798cfcea1861f2ec2369692e3fe19c91fd0338', 'job, wheel and fixture identity')
    check(len(data['results'])==16 and '18.' in data['postgres'], 'number of visits and PostgreSQL version')
    seed_evidence(data['seed'])
    check(data['oracles']==oracles,'all physical projections and full response references')
    expected_fresh=dict(customer='quiet', id=row_id(98),original={'open':10000},
                        changed={'open':9999,'ack':1},restored=True)
    check(data['freshness']==expected_fresh, 'actual status transition and restoration')
    cells=[]
    modes=[(m,r) for m in MODES for r in RATES]
    for pos,c in enumerate(data['results']):
        reverse=(data['order']=='reverse')!=bool(pos//8)
        schedule=list(reversed(modes)) if reverse else modes
        check((c['mode'],c['rate'])==schedule[pos%8] and c['visit']==(pos//8+1),'visit or mode order')
        aggregates=summarize_roles(*audit_cell(c,oracles))
        cells.append(dict(order=data['order'],visit=c['visit'],mode=c['mode'],rate=c['rate'],sql=c['sql'],roles=aggregates))
    return cells


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archives',type=Path,nargs=2)
    options=parser.parse_args()
    reports=[]
    oracles=response_oracles()
    for archive in options.archives:
        with gzip.open(archive,'rt') as f:
            reports.extend(audit_run(json.load(f),oracles))
    check(len(reports)==32 and {r['order'] for r in reports}=={'forward','reverse'},'two independent orders')
    print(json.dumps(reports,indent=2))
