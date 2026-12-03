"""Reconcile public synthetic receipt traces and aggregate only arms passing all semantic gates."""
import argparse
from collections import Counter
import gzip
import json
import math
from pathlib import Path


def nearest(values, fraction):
    return round(sorted(values)[math.ceil(len(values)*fraction)-1],3) if values else None


def inspect(arm):
    events = [e for stream in arm['requests'] for e in stream]
    accepted = [e for e in events if e[4] == 201]
    assert len(events) == arm['attempts'] and len(accepted) == arm['http_201']
    assert len(arm['requests']) == 8 and arm['threads'] * arm['processes'] == 8
    assert all(all(e[0] == client and e[1] == seq and e[3] >= e[2] for seq,e in enumerate(stream,1))
               for client,stream in enumerate(arm['requests']))
    failures = Counter()
    returned = [e[5] for e in accepted]
    if len(returned) != len(set(returned)):
        failures['receipt collision'] += 1
    if any(not e[9] for e in accepted):
        failures['individual response mismatch'] += 1
    if len(events) != len(accepted):
        failures['HTTP outcome'] += 1
    target='burst-0'
    expected = arm['seeds']
    rows={r['resource']:r for r in arm['after_storm'] if r['customer']=='sender'}
    if set(rows)!=set(expected):
        failures['parent membership'] += 1
    total_out_of_order=total_postack=0
    for resource,parent in expected.items():
        matching=[e for e in accepted if 'burst-'+str(e[0]%arm['parents']) == resource]
        if not matching or any(type(e[6]) is not int for e in matching):
            failures['missing receipt counter'] += 1
            continue
        count = len(matching)
        db = rows.get(resource,{})
        highest = max(matching,key=lambda e:e[6])
        if (sorted(e[6] for e in matching)!=list(range(1,count+1)) or
                (db.get('id'),db.get('duplicates'),db.get('receipt')) != (parent,count,highest[5]) or
                db.get('text') != f'provider-{highest[0]}-{highest[1]}'):
            failures['durable count/receipt'] += 1
        if arm['route']=='zabbix' and db.get('zabbix_event')!=str((highest[0]+10)*1000000+highest[1]):
            failures['durable Zabbix event ID'] += 1
        if resource == target:
            later=[e for e in matching if e[2]>arm['ack']['end_ms']]
            total_postack+=len(later)
            if not later or any(e[7:9] != ['ack',1] for e in later) or db.get('status')!='ack' or db.get('acks')!=1:
                failures['later ACK and history'] += 1
        elif db.get('status')!='open' or db.get('acks')!=0:
            failures['unacknowledged sibling changed state'] += 1
        peak=0
        for e in sorted(matching,key=lambda e:e[3]):
            total_out_of_order+=int(e[6]<peak)
            peak=max(peak,e[6])
    assert total_out_of_order==sum(x['HTTP_completion_inversions'] for x in arm['completion_order'].values())
    if sum(x['nonoverlap_inversions'] for x in arm['completion_order'].values()):
        failures['nonoverlap inversion'] += 1
    recovery=arm['recovery']
    ack=arm['ack']
    if not (ack['http']==200 and ack['accepted'] and ack['read_http']==200 and ack['target_ok']
            and ack['status']=='ack' and ack['history']==1 and ack['confirmed_ms']>=ack['end_ms']):
        failures['authenticated operator confirmation'] += 1
    if ([(r['http'],r['same_parent'],r['valid_payload'],r['status'],r['count'],r['acks']) for r in recovery] !=
            [(201,True,True,'closed',0,1),(201,True,True,'closed',1,1)]):
        failures['post-storm clear'] += 1
    prior=[r for r in arm['before'] if r['customer']=='foreign']
    current=[r for r in arm['after_recovery'] if r['customer']=='foreign']
    if prior!=current or len(prior)!=1:
        failures['foreign row'] += 1
    after=[r for r in arm['after_recovery'] if r['id']==expected[target]]
    if not after or (after[0]['status'],after[0]['receipt'],after[0]['acks'],after[0]['duplicates'])!=(
            'closed',recovery[-1]['receipt'],1,1):
        failures['persisted recovery'] += 1
    if failures:
        assert arm['quality_failures'], ('failure absent from driver classification',failures)
    if arm['quality_failures']:
        assert arm['reconciled_per_second'] is None
    else:
        assert not failures and arm['reconciled_per_second'] == round(len(accepted)/arm['elapsed_seconds'],3)
    return {'post_ack_requests':total_postack,'out_of_order_completions':total_out_of_order,
            'receiver_http_errors':len(events)-len(accepted),'independent_disagreements':dict(failures)}


def report(raw):
    assert raw['product']=='ee0a36cfec03187bd0c9863d9de663c9b92561b7'
    assert raw['rows']==100000 and raw['duration']==20
    assert [(a['rep'],a['processes'],a['parents']) for a in raw['arms']] == [
        (n,p,c) for n,order in ((1,[(1,1),(4,8),(1,8),(4,1)]),(2,[(4,1),(1,8),(4,8),(1,1)])) for p,c in order]
    by_arm={}
    for p in (1,4):
        for c in (1,8):
            arms=[a for a in raw['arms'] if a['processes']==p and a['parents']==c]
            checks=[inspect(a) for a in arms]
            qualified=all(not a['quality_failures'] for a in arms)
            times=[(e[3]-e[2]) for a in arms for stream in a['requests'] for e in stream if e[4]==201]
            accepted=sum(a['http_201'] for a in arms)
            wait_samples=sum(a['lock_waits']['samples'] for a in arms)
            statements=Counter()
            waiting_on = Counter()
            waiting_statements = Counter()
            for a in arms:
                waiting_on.update(a['lock_waits']['lock_backend_samples_by_event'])
                waiting_statements.update(a['lock_waits']['lock_backend_samples_by_statement'])
                for k,v in a['statement_costs'].items():
                    statements[k]+=v['execution_ms']
            if accepted:
                statements={k:round(n/accepted,3) for k,n in statements.items()}
            by_arm[f'{p}x{8//p}/{c} parents']={
                'qualified':qualified, 'attempts':sum(a['attempts'] for a in arms), 'http_201':accepted,
                'quality_dispositions':[a['quality_failures'] for a in arms],
                'qualified_per_s':round(accepted/sum(a['elapsed_seconds'] for a in arms),2) if qualified else None,
                'per_round_qualified_per_s':[a['reconciled_per_second'] for a in arms],
                'accepted_http_p50_p95_p99_ms':[nearest(times,q) for q in (.5,.95,.99)],
                'operator_ack_ms':[round(a['ack']['end_ms']-a['ack']['begin_ms'],2) for a in arms],
                'operator_ack_and_readback_ms':[round(a['ack']['confirmed_ms']-a['ack']['begin_ms'],2) for a in arms],
                'later_ack_parent_duplicates':sum(c['post_ack_requests'] for c in checks),
                'completion_inversions':sum(c['out_of_order_completions'] for c in checks),
                'lock_sample_percent':round(100*sum(a['lock_waits']['ticks_with_lock_wait'] for a in arms)/wait_samples,2),
                'peak_lock_waiters':max(a['lock_waits']['peak_waiting_backends'] for a in arms),
                'waiting_backend_samples_by_event':dict(waiting_on),
                'waiting_backend_samples_by_statement':dict(waiting_statements),
                'db_exec_ms_per_201':statements,
                'worker_cpu_ms_per_201':round(1000*sum(sum(a['worker_cpu_seconds']) for a in arms)/accepted,3) if accepted else None,
                'WAL_bytes_per_201':round(sum(a['wal_bytes'] for a in arms)/accepted,1) if accepted else None}
    return by_arm


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw_file',type=Path)
    args=parser.parse_args()
    with gzip.open(args.raw_file,'rt') as stream:
        print(json.dumps(report(json.load(stream)),indent=2))
