"""Recompute slot use, scope gates and per-operator results from both independent-badge records."""
import argparse
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
from audit_queue_cadence import check, OFFSETS, response_oracles, row_id, seed_evidence, SOURCE, stats, WHEEL

STUDY='58c7732e8a5bc9de3d2ccb1338989199ffe4af8e'
ORDERS=('eighth','detached','rows')


def peak(intervals):
    changes=[]
    for start,end in intervals:
        check(end>=start, 'noncausal HTTP interval')
        if start<end:
            changes.extend(((start,1),(end,-1)))
    active=high=0
    for _,delta in sorted(changes):
        active+=delta
        check(active>=0,'invalid stop')
        high=max(high,active)
    check(active==0,'undrained HTTP slots')
    return high


def confirm_gate(obj,identity):
    role,cut,gen=identity
    other_role,other_cut,other_gen=obj['gate']['active']
    check(obj['identity']==identity and other_role==role and gen<=other_gen<=3, 'request identity')
    first_cut='earlier' if role=='large' else 'full'
    expected_cut=first_cut if other_gen in (1,3) else ('full' if first_cut=='earlier' else 'earlier')
    check(other_cut==expected_cut and obj['gate']['accepted']==(identity==obj['gate']['active']), 'generation gate')


def load_cell(cell,oracle):
    mode=cell['mode']
    check(len(cell['samples'])==192 and cell['rate']==96, 'offered schedule')
    work={'large':Counter(),'quiet':Counter()}
    visible=defaultdict(list)
    badge_delay=defaultdict(list)
    finish=defaultdict(list)
    intervals=[]
    badges=[]
    keyed=defaultdict(list)
    previous={}
    pending_rows=defaultdict(list)
    reasons=Counter()
    for n,s in enumerate(cell['samples']):
        wave,tab=divmod(n,8)
        role='large' if tab%2==0 else 'quiet'
        cut='earlier' if (wave//8+tab)%2==0 else 'full'
        ident=[role,cut,wave//8+1]
        due=round(wave*8000/96+OFFSETS[tab],3)
        scheduled=mode!='rows' and (wave+tab)%8==0
        check((s['tab'],s['wave'],s['role'],s['cut'],s['identity'],s['due'])==(tab,wave,role,cut,ident,due)
              and s['planned_count']==scheduled,'offer identity and count schedule')
        reason=s['badge_policy']
        allowed={'not_due'} if not scheduled else {'with_row','row_busy'} if mode=='eighth' else {
            'independent','badge_cap','same_filter_pending'}
        check(reason in allowed, 'badge scheduling disposition')
        reasons[reason]+=1
        record=work[role];record['offered']+=1;record['badge_due']+=scheduled
        r,b=s['row'],s['badge']
        if r is None:
            check(tab in previous and previous[tab]>=due-.5,'skipped tab was idle')
            record['row_skipped']+=1
        else:
            confirm_gate(r,ident)
            check(r['digest']==oracle[role+'/'+cut]['queue'] and 3500<r['bytes']<3700, 'independent scoped row projection')
            check(due-.05<=r['start']<=r['visible']<=r['finish'], 'row timestamps')
            previous[tab]=r['finish']
            pending_rows[tab].append((r['start'],r['finish']))
            intervals.append((r['start'],r['visible']))
            visible[role].append(r['visible']-due);finish[role].append(r['finish']-due)
            record['row_returned']+=1
            record['row_applied']+=r['gate']['accepted']
        check(bool(b)==(reason in ('with_row','independent')), 'scheduled vs dispatched count')
        if b is not None:
            confirm_gate(b,ident)
            check(b['bytes']=={'large/earlier':162,'large/full':163,'quiet/earlier':138,'quiet/full':141}[role+'/'+cut],
                  'exact count wire body size')
            check(due-.05<=b['start']<=b['finish'],'badge timing')
            if mode=='eighth':
                check(r and r['visible']<=b['start']<=b['finish']<=r['finish'],'sequential count order')
            badges.append((b['start'],b['finish']))
            keyed[tab,role,cut].append((b['start'],b['finish']))
            record['badge_returned']+=1;record['badge_applied']+=b['gate']['accepted']
            badge_delay[role].append(b['finish']-due)
    overlaps=Counter()
    for ix,offer in enumerate(cell['samples']):
        if not offer['badge'] or offer['role']!='large' or ix+8>=len(cell['samples']):
            continue
        following=cell['samples'][ix+8]
        check(following['tab']==offer['tab'], 'same tab in next wave')
        b=offer['badge']
        overlaps['subsequent_offers']+=1
        overlaps['badge_pending_at_next_offer']+=b['finish']>following['due']
        next_row=following['row']
        overlaps['next_row_overlaps_badge']+=bool(next_row and b['start']<next_row['visible'] and
                                                     b['finish']>next_row['start'])
    all_occupied=peak(intervals+badges)
    check(all_occupied<=8 and all(peak(v)<=1 for v in pending_rows.values()), 'eight global HTTP slots or one row per tab')
    check(all(peak(v)<=1 for v in keyed.values()), 'one badge per tab/filter')
    if mode=='detached':
        check(peak(badges)<=2, 'two independent badge slots')
    sql={k:sum(v[k] for v in work.values()) for k in ('row_returned','badge_returned')}
    check(cell['sql']==dict(queue=sql['row_returned'],counts=sql['badge_returned'],full=0), 'physical SQL evidence')
    for role,c in work.items():
        check(c['offered']==96 and c['row_returned']+c['row_skipped']==96 and c['badge_due']==(0 if mode=='rows' else 12),
              'tenant denominators')
    return dict(mode=mode,visit=cell['visit'],stats=work,sql=cell['sql'],max_active_http=all_occupied,
                max_active_badges=peak(badges),reason=reasons,large_badge_overlap=overlaps,
                timings={r:dict(rows=stats(visible[r]),ready=stats(finish[r]),badge=stats(badge_delay[r])) for r in work})


def audit(data):
    oracle=response_oracles()
    check(data['source']==SOURCE and data['fixture']==STUDY and data['wheel']==WHEEL and data['oracles']==oracle,
          'source and independently modeled compact projection')
    seed_evidence(data['seed'])
    check(data['freshness']==dict(customer='quiet',id=row_id(98),original={'open':10000},
                                  changed={'open':9999,'ack':1},restored=True), 'committed status and restoration')
    g=data['generation_proof']
    one,two,three=['quiet','full',1],['quiet','earlier',2],['quiet','full',3]
    check(g==dict(original=one,earlier=two,present=three,first=dict(active=one,accepted=True),
                  wrong_cut=dict(active=two,accepted=False),wrong_generation=dict(active=three,accepted=False),
                  current=dict(active=three,accepted=True),bytes=[141,141]), 'stale completion controls')
    rows=[]
    check(len(data['results'])==6,'two visits')
    for ix,cell in enumerate(data['results']):
        flipped=(data['order']=='reverse')!=bool(ix//3)
        check(cell['mode']==(tuple(reversed(ORDERS)) if flipped else ORDERS)[ix%3] and cell['visit']==ix//3+1,'order')
        rows.append(dict(order=data['order'],**load_cell(cell,oracle)))
    return rows


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archives',type=Path,nargs=2)
    options=parser.parse_args()
    rows=[]
    for file in options.archives:
        with gzip.open(file,'rt') as f:
            rows.extend(audit(json.load(f)))
    check({r['order'] for r in rows}=={'forward','reverse'},'both runners')
    print(json.dumps(rows,indent=2))
