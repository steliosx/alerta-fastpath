"""Two 35-minute continuous, fixed-demand phases against identical indexed database copies."""
import argparse
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))
from duplicates import cpu_limits
from run import LANES, FASTPATH, STOCK, ensure, matrix, phase, seed, summary


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def condition(args, lab, env, unused, cmd, sql, stock, harness):
    keys, expected, _ = seed(lab,env,cmd,sql,args.rig)
    slots = args.seconds * args.rate // len(LANES)
    targets = sql('seed',f"SELECT id FROM alerts WHERE customer='ops' ORDER BY id LIMIT {slots}").splitlines()
    ensure(len(targets)==slots and len(set(targets))==slots,'Fixture cannot provide a unique target for every ACK slot')
    with (lab/'conf.py').open('a') as cfg:
        cfg.write("\nFASTPATH_PAIRED_COUNTS = os.environ.get('PAIR_COUNTS') == 'on'\n")
    sql('seed',"ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'")
    cmd('pg_ctl','-D',lab/'pg','-l',lab/'pg.log','-w','restart')
    sql('seed','CREATE EXTENSION pg_stat_statements')
    settings = json.loads(sql('seed', """SELECT json_object_agg(name,setting||COALESCE(unit,'')) FROM pg_settings
        WHERE name IN ('checkpoint_timeout','checkpoint_completion_target','max_wal_size','shared_buffers',
        'autovacuum','autovacuum_naptime','autovacuum_vacuum_scale_factor','max_parallel_workers_per_gather',
        'synchronous_commit','fsync','full_page_writes','block_size')"""))
    ensure(settings['checkpoint_timeout']=='300s' and settings['autovacuum']=='on' and settings['fsync']=='on',
           'Checkpoint, vacuum or durability configuration differs')
    os.environ['CHECK_LEGACY_TOTALS'] = str(args.rows)
    arms = ['stock_pgb','fastpath_native']
    if args.order=='fastpath-first':
        arms.reverse()
    results = []
    for arm in arms:
        data=phase(arm,args.rate,args.seconds,0,lab,dict(env,PAIR_COUNTS='on' if arm=='fastpath_native' else 'off'),
                   cmd,sql,args.rig,keys,expected,targets,pilot_layout=True,processes=2,threads=4,monitor=True,sustained=True)
        raw=args.output / (arm+'.json.gz')
        with raw.open('wb') as handle, gzip.GzipFile(fileobj=handle,mode='wb',mtime=0) as compressed:
            compressed.write(json.dumps(data,separators=(',',':')).encode())
        windows=per_window(data,args.rate,args.seconds,args.window)
        slim={'arm':arm,'raw_name':raw.name,'raw_sha256':sha(raw),'raw_bytes':raw.stat().st_size,
              'verified_ack_histories':data['verified_ack_histories'],'verified_sender_receipts':data['verified_sender_receipts'],
              'observed_seconds':data['seconds_observed'],'confirmed_foreign_404':data['foreign_control_http'],
              'windows':windows,'lane_totals':{lane:{k:v for k,v in r.items() if k!='samples'} for lane,r in data['lanes'].items()},
              'reconciliation':data['observed']['reconciliation'],'count_signatures':data['observed']['count_signatures'],
              'resources':totals(data['observed']['pg_samples'])}
        results.append(slim)
        print(arm,'verified',sum(r['completed'] for r in slim['lane_totals'].values()),'ACKs',slim['verified_ack_histories'],
              'time',slim['observed_seconds'],'SHA256',slim['raw_sha256'],file=sys.stderr,flush=True)
    return {'driver':harness,'fastpath':FASTPATH,'stock':stock,'postgres':cmd('postgres','--version'),
            'cpu':cpu_limits(),'rows':args.rows,'seconds':args.seconds,'rate':args.rate,'window_seconds':args.window,
            'order':args.order,'workers':2,'threads':4,'db_application_slots':8,'settings':settings,'results':results,
            'wheel_sha256':{kind:sha(next((args.rig/kind/'wheels').glob('*.whl'))) for kind in ('stock','fastpath')}}


def totals(samples):
    first,last=samples[0],samples[-1]
    fields=('wal_lsn_bytes','checkpoints_timed','checkpoints_req','buffers_checkpoint','checkpoint_write_time',
            'autovacuum_count','autoanalyze_count','n_tup_upd','n_tup_hot_upd','sessions','worker_cpu_seconds')
    result={k:round(last[k]-first[k],3) for k in fields}
    for k in ('client','running','parallel','vacuum','n_dead_tup','worker_pss_kib'):
        result[k+'_peak']=max(r[k] for r in samples)
    result.update(sample_count=len(samples),worker_pss_start_kib=first['worker_pss_kib'],worker_pss_end_kib=last['worker_pss_kib'])
    return result


def per_window(data,rate,seconds,window):
    windows=[]
    samples=data['observed']['pg_samples']
    for begin in range(0,seconds,window):
        end=min(seconds,begin+window)
        buckets={}
        for i,lane in enumerate(LANES):
            records=data['lanes'][lane]['samples']
            subset=[r for r in records if begin*rate<=i+r[0]*len(LANES)<end*rate]
            offered=len(range(i+begin*rate,end*rate,len(LANES)))
            buckets[lane]={'offered':offered,'completed':len(subset),'missed':offered-len(subset),
                           'offer_to_result_ms':summary([r[1] for r in subset]),'service_ms':summary([r[2] for r in subset])}
        s0=min(samples,key=lambda r:abs(r['seconds']-begin))
        s1=min(samples,key=lambda r:abs(r['seconds']-end))
        span=[r for r in samples if s0['seconds']<=r['seconds']<=s1['seconds']]
        windows.append({'begin_s':begin,'end_s':end,'lanes':buckets,'resources':totals(span)})
    return windows


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--disposable-local',action='store_true',required=True)
    p.add_argument('--rig',type=Path,required=True)
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--order',choices=('stock-first','fastpath-first'),required=True)
    p.add_argument('--smoke',action='store_true')
    a=p.parse_args()
    a.rows,a.seconds,a.rate,a.window=(4000,12,32,4) if a.smoke else (200000,2100,96,300)
    a.output.mkdir(parents=True,exist_ok=False)
    with TemporaryDirectory(prefix='fp-sustained-') as directory:
        doc=matrix(Path(directory),a,experiment=lambda *x:condition(a,*x),baseline=STOCK)
    (a.output/'summary.json').write_text(json.dumps(doc,indent=2)+'\n')
