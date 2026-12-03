"""Reconcile real PostgreSQL client opens with authenticated page traffic in each phase."""
from itertools import product
import gzip
import json
from pathlib import Path
from statistics import median

from audit_ha_page_pool_key import verify

HARNESS = '9d3e650560bc1548f85b4eda67a0b8cdfb086c7f'
ARMS = tuple(product(('native','pgbouncer','layered'), ('ordinary',), (1,2)))


def audit(d):
    mode, timings, routes = verify(d,modes=ARMS,harness=HARNESS)
    counters=[]
    for phase in d['phases']:
        start = phase['connections_before']
        end = phase['connections_after']
        assert 0 <= start['postgres_sessions'] <= 4 and 0 <= end['postgres_sessions'] <= 4
        assert set(start['clients']) == set(end['clients']) == {'a-app1','a-app2','b-app1','b-app2'}
        delta = {app:end['clients'][app]-n for app,n in start['clients'].items()}
        assert min(delta.values())>=0
        counters.append({'writer':phase['writer'],'clients':delta,'opens':sum(delta.values()),
                         'before_pg':start['postgres_sessions'],'after_pg':end['postgres_sessions']})
    return mode,timings,routes,counters


if __name__=='__main__':
    root=Path(__file__).resolve().parent/'results'
    found=set()
    for f in sorted(root.glob('2026-12-03-pgbouncer-client-*.json.gz')):
        with gzip.open(f,'rt') as raw:
            mode, by_route, _, counters=audit(json.load(raw))
        assert mode not in found
        found.add(mode)
        print(*mode, counters)
        for key in sorted(by_route):
            print(*key, len(by_route[key]),round(median(by_route[key]),2))
    assert found==set(ARMS)
