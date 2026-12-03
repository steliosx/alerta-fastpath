"""Independently audit all WSGI offers and the worker, SQL and tenant results from both jobs."""
import argparse
from collections import Counter, defaultdict
import gzip
from hashlib import md5, sha256
from itertools import islice
import json
from math import ceil
from pathlib import Path
from statistics import median
from uuid import UUID

HERE = Path(__file__).resolve().parents[1] / 'results'
MODES = [('gunicorn', 2, 4), ('uwsgi', 8, 1), ('gunicorn', 8, 1), ('uwsgi', 2, 4)]
LOADS = [('quiet', 32), ('shared', 96), ('quiet', 96), ('shared', 32)]
OFFSETS_MS = [0, 4, 11, 19, 32, 43, 57, 73]
HARN = '8ef3d522b4932015a38b2aa5dc9ac9e7eb878c8d'
WHEEL = '3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef'
PRODUCT = 'bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c'
PRIOR = '3bc39d308eee4e99d9bf08f70aae0c338500c36835c004a4515cb5474a07b514'


def check(value, label):
    if not value:
        raise ValueError(label)


def summarize(seq):
    values = sorted(seq)
    return dict(n=len(seq), median=round(median(values), 2), p95=round(values[ceil(len(values)*.95)-1], 2))


def verify_seed(seed):
    schema = {'id': 'text', 'severity': 'text', 'status': 'text', 'customer': 'text',
              'last_receive_time': 'timestamp without time zone'}
    expected = [['large', 'critical', 'open', 10_000], ['large', 'normal', 'open', 590_000],
                ['other', 'normal', 'open', 390_000], ['quiet', 'normal', 'open', 10_000]]
    check(seed['schema'] == schema and seed['distributions'] == expected, 'million-row seed')
    for role, accepts in [('large', lambda i: i % 100 < 60), ('quiet', lambda i: i % 100 == 98)]:
        numbers = islice((i for i in range(1_000_000, 0, -1) if accepts(i)), 100)
        ids = [str(UUID(md5(f'pool-{i}'.encode(), usedforsecurity=False).hexdigest())) for i in numbers]
        check(seed['top_ids_sha256'][role] == sha256('\n'.join(ids).encode()).hexdigest(), (role, 'top 100'))


def reference():
    p = HERE / '2026-12-03-concurrent-full-pages.json.gz'
    check(sha256(p.read_bytes()).hexdigest()==PRIOR, 'earlier verified full response reference')
    with gzip.open(p,'rt') as f:
        prior=json.load(f)['case_oracles']
    totals = dict([('large/full',600000), ('quiet/full',10000), ('large/earlier',599990), ('quiet/earlier',9999)])
    check(all(v['total']==totals[k] for k,v in prior.items()) and set(prior)==set(totals), 'cutoff reference')
    return {k:{field:v[field] for field in ('total','digest')} for k,v in prior.items()}


def audit_load(load, oracles):
    rate, mix = load['rate'], load['mix']
    samples = load['samples']
    check(len(samples)==192 and abs(load['period_s'] - 8/rate)<1e-8, '8 tabs x 24 offers')
    accepted, skipped = defaultdict(list), Counter()
    last = {}
    byte_sizes = {'quiet/full':8451, 'quiet/earlier':8448, 'large/full':8477, 'large/earlier':8473}
    for n, sample in enumerate(samples):
        tab, wave = n % 8, n // 8
        role = 'large' if mix=='shared' and tab%2==0 else 'quiet'
        cutoff = 'earlier' if (wave+tab)%4==0 else 'full'
        expected = round(wave*8000/rate + OFFSETS_MS[tab], 1)
        check((sample['tab'],sample['wave'],sample['role'],sample['cut'])==(tab,wave,role,cutoff) and
              abs(sample['offer_ms']-expected)<.011, 'offered work and scheduled time')
        if sample['status']=='skipped_busy_tab':
            check(tab in last and last[tab]['finish_ms'] >= sample['offer_ms']-.1, 'skip requires previous request still pending')
            check(set(sample)=={'tab','role','cut','wave','offer_ms','status'}, 'skipped work was not sent')
            skipped[role] += 1
            continue
        check(sample['status']=='ok', 'HTTP error')
        check(sample['begin_ms']>=sample['offer_ms']-.2 and sample['finish_ms']>=sample['begin_ms'] and
              0 < sample['ms'] <= sample['finish_ms'] - sample['begin_ms'] + .05, 'latency')
        check(tab not in last or sample['begin_ms']>=last[tab]['finish_ms'], 'tab overlap')
        last[tab]=sample
        key=role+'/'+cutoff
        check(sample['digest']==oracles[key]['digest'] and sample['bytes']==byte_sizes[key], (key,'response body'))
        accepted[role].append(sample)
    statuses=Counter(r['status'] for r in samples)
    check(statuses==load['outcomes'] and sum(statuses.values())==192, 'all offers')
    sql=load['statements']
    check(set(sql)=={'combined'} and sql['combined']['calls']==statuses['ok'], 'one coherent query per completion')
    statement=sql['combined']
    check(statement['paired'] is True and statement['temp_written']==statement['workers_planned']==statement['workers_launched']==0
          and statement['exec_ms']>0 and statement['buffers']>0, 'paired query and PostgreSQL counters')
    check(load['snapshots']>0 and 0<=load['max_active_sessions']<=8 and
          load['max_simultaneous_workers']==load['worker_samples']==load['samples_with_workers']==0, 'database activity')
    last_finish=max(s['finish_ms'] for ps in accepted.values() for s in ps)
    check(abs(load['duration_s']-max(24*8/rate,last_finish/1000))<.00011, 'timed interval and drain')
    return [{'role':role,'ok':len(accepted[role]),'skip':skipped[role], 'http_ms':summarize([s['ms'] for s in accepted[role]]),
             'offer_to_finish_ms':summarize([s['finish_ms']-s['offer_ms'] for s in accepted[role]])}
            for role in sorted(accepted)]


def audit(data, oracles):
    check(data['harness']==HARN and data['wheel']==WHEEL and data['product']==PRODUCT, 'exact source')
    check(data['software']=={'gunicorn':'gunicorn (version 27.0.1)','uwsgi':'2.0.31'}
          and '18.7' in data['postgres'], 'database and HTTP server')
    verify_seed(data['seed'])
    check(data['oracles']==oracles, 'both cutoff families matched previous full response digests')
    cells=data['results']
    check(len(cells)==8 and data['order'] in ('forward','reverse'), 'visit count')
    rows=[]
    for pos,cell in enumerate(cells):
        visit=pos//4
        reverse=(data['order']=='reverse')!=bool(visit)
        target=list(reversed(MODES)) if reverse else MODES
        mode=(cell['software'],cell['processes'],cell['threads'])
        check(mode==target[pos%4] and mode[1]*mode[2]==8 and cell['position']==pos and cell['visit']==visit+1,'worker mode order')
        before,after=cell['before'],cell['after']
        check(before['worker_pss_mib']>0 and after['worker_pss_mib']>0 and
              after['worker_cpu_s']>=before['worker_cpu_s']>=0 and cell['boot_seconds']>0, 'PSS and CPU samples')
        workload=list(reversed(LOADS)) if reverse else LOADS
        check([(l['mix'],l['rate']) for l in cell['loads']]==workload, 'mixed and quiet order')
        for l in cell['loads']:
            rows.append(dict(order=data['order'],visit=visit+1,mode=list(mode), rate=l['rate'],mix=l['mix'],
                             worker_pss_mib=after['worker_pss_mib'],seconds=l['duration_s'],
                             query_ms_per_completed=round(l['statements']['combined']['exec_ms']/l['outcomes']['ok'],3),
                             roles=audit_load(l,oracles)))
    return rows


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archives',nargs=2,type=Path)
    args=parser.parse_args()
    oracles=reference()
    results=[]
    for archive in args.archives:
        with gzip.open(archive,'rt') as f:
            results.extend(audit(json.load(f),oracles))
    check(len(results)==64 and {r['order'] for r in results}=={'forward','reverse'},'both independent runner orders')
    print(json.dumps(results,indent=2))
