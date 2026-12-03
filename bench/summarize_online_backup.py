"""Validate PITR receipts and summarize matched backup and control traffic."""
import argparse
import gzip
import json
import math
from pathlib import Path


def require(value, why):
    if not value:
        raise ValueError(why)


def lsn(value):
    high, low = value.split('/')
    return (int(high,16)<<32)+int(low,16)


def quantiles(values):
    values=sorted(values)
    if not values:
        return None
    return [round(values[math.ceil(len(values)*q)-1],3) for q in (.5,.95,.99)]


def verify_receipts(phase):
    fence=phase['fence']
    first=fence['source_at_fence']
    later=fence['source_after_fence']
    require(first['ack_receipts']=={'completed':1} and later['ack_receipts']=={'completed':2}
            and first['desks']['keep'][0]=='ack' and first['desks']['keep'][-1]==1
            and first['desks']['exclude'][0]=='open' and first['desks']['exclude'][-1]==0
            and later['desks']['exclude'][0]=='ack' and later['desks']['exclude'][-1]==1,'Wrong durable ACK receipt cutoff')
    require(phase['wal_lsn_bytes']==lsn(phase['metrics_after']['lsn'])-lsn(phase['metrics_before']['lsn']),
            'Wrong physical WAL interval')
    for route in ('generic','zabbix'):
        earlier=first['senders'][route]
        post=later['senders'][route]
        n=phase['confirmed_counts_including_warm'][route]
        require(earlier[0]==post[0] and earlier[1]==n+1 and post[1]==n+2
                and earlier[2]==fence['positive_identities']['keep'][route]
                and post[2]==fence['positive_identities']['exclude'][route]
                and earlier[2]!=post[2] and earlier[3:]==post[3:] and earlier[3]==100,
                'Sender parent, count, exact receipt or immutable history mismatch')


def verify_restore(phase):
    backup=phase['backup']
    restore=phase['restore']
    fence=phase['fence']
    first=fence['source_at_fence']
    later=fence['source_after_fence']
    require(lsn(backup['base_wal_ranges'][-1]['End-LSN'])<lsn(fence['restore_point_lsn']),
            'Target does not need WAL beyond the base')
    require(restore['pg_verifybackup']=='passed' and restore['server_reported_named_stop']
            and restore['restored_state']==first and restore['restored_state']!=later
            and restore['restored_timeline']>restore['source_timeline']
            and restore['restored_http_verified'] and restore['foreign_read_http']==404
            and restore['retained_ack_replay_created_no_write_to_target_or_receipt'], 'Restore/PITR verification failure')


def verify(raw):
    require(raw['application']=='a6de776d6173f978aba4dbc19b61c40fce87549d' and raw['rows']==100000
            and raw['checkpoint_option']=='fast' and raw['maximum_backup_KiB_per_second']==12288,'Wrong scope')
    modes = [p['mode'] for p in raw['phases']]
    expected = ['mixed_control','mixed_backup','quiet_backup','quiet_backup','mixed_backup','mixed_control']
    require(modes == (['mixed_backup'] if raw['smoke'] else expected), 'Wrong comparison order')
    for phase in raw['phases']:
        verify_receipts(phase)
        if phase['mode']=='quiet_backup':
            require(not phase['lanes'],'Unexpected workload in quiet backup')
        else:
            require(set(phase['lanes'])==set(raw['rates']), 'Missing authenticated lane')
            for name, samples in phase['lanes'].items():
                slots=[r[0] for r in samples['requests']]
                require(samples['offered']==raw['rates'][name]*raw['schedule_seconds'] and not samples['errors']
                        and samples['missed']+len(slots)==samples['offered'] and len(set(slots))==len(slots), 'Lost slot')
        backup=phase['backup']
        restore=phase['restore']
        if phase['mode']=='mixed_control':
            require(backup is None and restore is None,'Control took a backup')
        else:
            require(backup['end_ms']>backup['begin_ms']>=raw['backup_launch_second']*1000
                    and backup['file_count']>0 and backup['manifest_file_bytes']>0,'Missing physical backup')
            verify_restore(phase)


def summarize(raw):
    verify(raw)
    summaries={}
    for mode in ('mixed_control','mixed_backup','quiet_backup'):
        phases=[p for p in raw['phases'] if p['mode']==mode]
        if not phases:
            continue
        measures=[]
        for p in phases:
            before=p['metrics_before']
            after=p['metrics_after']
            counter={k:after['checkpointer'][k]-before['checkpointer'][k] for k in before['checkpointer']}
            bywal={k:after[k]-before[k] for k in ('wal_records','wal_full_page_images','wal_record_bytes')}
            row={'cycle':p['cycle'],'wal_lsn_bytes':p['wal_lsn_bytes'],'checkpointer':counter,'wal_counters':bywal}
            if p['backup']:
                row.update({k:p['backup'][k] for k in ('begin_ms','end_ms','duration_ms','file_count','manifest_file_bytes')})
                row.update({k:p['restore'][k] for k in ('verify_ms','copy_to_db_verified_ms')})
            measures.append(row)
        lanes={}
        for lane in raw['rates']:
            all_ms=[]
            during=[]
            rounds=[]
            missed=0
            for p in phases:
                if lane not in p['lanes']:
                    continue
                data=p['lanes'][lane]
                missed+=data['missed']
                values=[r[2] for r in data['requests']]
                all_ms.extend(values)
                # Use the actual same-cycle live backup interval for the no-backup control.
                matched=next(x for x in raw['phases'] if x['cycle']==p['cycle'] and x['mode']=='mixed_backup')
                b=matched['backup']
                inside=[ms for _,start,ms in data['requests'] if b['begin_ms']<=start<b['end_ms']]
                during.extend(inside)
                rounds.append({'completed':len(values),'p99_ms':quantiles(values)[2],
                               'inside_p95_ms':quantiles(inside)[1],'inside_p99_ms':quantiles(inside)[2]})
            if all_ms:
                lanes[lane]={'completed':len(all_ms),'missed':missed,'errors':0,'p50_95_99':quantiles(all_ms),
                             'inside_completed':len(during),'inside_p50_95_99':quantiles(during),'rounds':rounds}
        summaries[mode]={'lanes':lanes,'phases':measures}
    return summaries


if __name__=='__main__':
    arg=argparse.ArgumentParser(description=__doc__)
    arg.add_argument('record',type=Path)
    args=arg.parse_args()
    opener=gzip.open if args.record.suffix=='.gz' else open
    with opener(args.record,'rt') as stream:
        print(json.dumps(summarize(json.load(stream)),indent=2))
