"""Summarize a compressed result as within-pair deltas (3.14 minus 3.12)."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median


def summary(result):
    rows=[]
    for shape in ('shallow','deep'):
        for flow in ('detail','duplicate','ack'):
            metrics={}
            for key in ('worker_cpu_ms','wall_ms'):
                control=[]
                candidate=[]
                by_round=[]
                for trial in result['rounds']:
                    arms=trial['samples'][shape]
                    a=[r[key] for r in arms['312'][flow]]
                    b=[r[key] for r in arms['314'][flow]]
                    if len(a)!=len(b) or not a:
                        raise ValueError('Unmatched pair count')
                    control.extend(a)
                    candidate.extend(b)
                    by_round.append(round(median(y-x for x,y in zip(a,b)),3))
                delta=median(y-x for x,y in zip(control,candidate))
                metrics[key]={'pairs':len(control),'stock_median':round(median(control),3),
                    'candidate_median':round(median(candidate),3),'paired_delta_ms':round(delta,3),
                    'paired_percent':round(100*delta/median(control),1),'round_deltas_ms':by_round}
            rows.append(dict(shape=shape,flow=flow,**metrics))
    return rows


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('result',type=Path)
    args=parser.parse_args()
    with gzip.open(args.result,'rt') as file:
        print(json.dumps(summary(json.load(file)),indent=2))
