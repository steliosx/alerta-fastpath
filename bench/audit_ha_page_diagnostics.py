"""Inspect the two retained HAProxy runtime traces and physical action histories using only Python."""
from collections import Counter
import argparse
from hashlib import md5, sha256
import gzip
import json
from pathlib import Path
from statistics import median
from uuid import UUID


SOURCE = 'c2692b2da456fb8207eb9e69735cccc8950158bb'
APPLICATION = '8a3dc6ee93218a8cb7a207516fdb227d637d58c6'
RESULTS = Path(__file__).resolve().parent / 'results'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def row_id(n):
    return str(UUID(bytes=md5(f'pool-{n}'.encode(), usedforsecurity=False).digest()))


def audit_actions(cut, journal):
    require(cut['facts']['patroni_http'] in (200, 202), 'planned Patroni switch')
    new = cut['facts']['samples']
    journal.extend(new)
    attempts = {r['id']: r for r in journal}
    require(len(attempts) == len(journal), 'distinct action targets')
    physical = cut['physical']
    require(physical['valid'] and physical['physical_equal'] and physical['replay_fence'], 'physical proof')
    ids = set(attempts)
    require(ids == physical['baseline_for_targets'].keys(), 'baseline coverage')
    canonical = physical['members']['a']
    require(canonical == physical['members']['b'], 'identical full action and control records on both members')
    current = {r['id']: r for r in canonical['attempts']}
    require(len(current) == len(canonical['attempts']) == len(attempts) and ids == current.keys(), 'full attempt coverage')
    require(canonical['ids_examined'] == 1604 and canonical['untouched_control_count'] == 1604-len(ids), 'untouched control population')
    require(not canonical['changed_control_ids'] and len(bytes.fromhex(canonical['controls_before_sha256'])) == 32
            and canonical['controls_before_sha256'] == canonical['controls_after_sha256'], 'untouched population hash')
    for n, tenant in ((1801, 'west'), (1802, 'west'), (2000, 'east'), (2100, 'east')):
        control = physical['explicit_controls'][row_id(n)]
        name, state, history = control['a']
        require(control['a'] == control['b'] and (name,state,len(history)) == (tenant,'open',1), 'untouched control row')
        require(history[0]['id'] == row_id(n) and history[0]['type'] == 'status' and history[0]['text'] == 'seed',
                'untouched control seed history')
    for ident, response in attempts.items():
        evidence = current[ident]
        seeded = physical['baseline_for_targets'][ident]
        require((evidence['put'], evidence['accepted'], evidence['get'], evidence['confirmed']) ==
                (response['put_status'], response['accepted'], response['get_status'], response['confirmed']), 'HTTP ledger')
        tenant, state, history = evidence['row']
        require(tenant == 'west' and seeded[1] == 'open' and len(seeded[2]) == 1, 'attempted west alert')
        if evidence['classification'] == 'untouched':
            require(not response['accepted'] and seeded == evidence['row'], 'unacknowledged untouched row')
            continue
        require(evidence['classification'] == 'applied_once' and state == 'ack' and len(history) == 2,
                'accepted rows must have exactly one additional effect')
        new_entries = [e for e in history if e != seeded[2][0]]
        require(history.count(seeded[2][0]) == len(new_entries) == 1, 'seed and action history')
        h = new_entries[0]
        require((h['id'], h['text'], h['type'], h['status'], h['user']) ==
                (ident, 'desk-'+ident, 'ack', 'ack', 'desk@example.invalid'), 'exact action history')
    classifications = Counter(current[a['id']]['classification'] for a in new if not a['accepted'])
    print(f"  {cut['facts']['from']}->{cut['facts']['to']} physical: "
          f"{sum(a['accepted'] for a in new)}/{len(new)} HTTP accepted; "
          f"{sum(a['accepted'] and not a['confirmed'] for a in new)} accepted but unconfirmed by immediate GET; "
          f"{dict(classifications)} among other responses; {canonical['untouched_control_count']} cumulative untouched controls")


def audit(path, slot):
    compressed = path.read_bytes()
    d = json.loads(gzip.decompress(compressed))
    require((d['application'],d['harness'],d['coherent_slot'],d['rows'],d['rtt_ms']) ==
            (APPLICATION,SOURCE,slot,12000,50), 'exact application, diagnostic source and configuration')
    print(f"\ncoherent slot {slot}: {len(compressed)} bytes SHA256 {sha256(compressed).hexdigest()}")
    names = d['haproxy']['fields']
    records = d['haproxy']['records']
    require(records and all(a['ms'] <= b['ms'] for a,b in zip(records,records[1:])), 'ordered observations')
    marks = {r['mark']: r for r in records if r['mark'] is not None}
    require(len(marks) == sum(r['mark'] is not None for r in records), 'unique trace marks')
    require(all('error' not in r[s] and len(r[s]) == 6 for r in records for s in ('a','b')),
            'continuous complete six-server read-only snapshots at both sites')
    def state(r, site, k):
        return dict(zip(names, r[site][k], strict=True))
    require([p['writer'] for p in d['phases']] == ['a','b','a'], 'A/B/A page phases')
    for i, p in enumerate(d['phases']):
        leader = p['writer']
        begin = marks[f'phase-{i}-before-pages']
        end = marks[f'phase-{i}-after-pages']
        within = [r for r in records if begin['ms'] <= r['ms'] <= end['ms']]
        require(len(within) > 2 and len(p['samples']) == 208, 'timed phase and live trace')
        hits = Counter()
        for row in p['samples']:
            require(begin['ms'] <= row['start_ms'] <= row['finish_ms'] <= end['ms'], 'page timing inside trace')
            coherent = row['app'].endswith('app'+str(slot))
            require(row['statements'] == ('combined' if coherent else 'counts,list'), 'observed public SQL')
            require(row['option'] == ('coherent' if coherent else 'split'), 'observed app mode')
            if row['path'] == 'ingress':
                require(row['app'].startswith(leader+'-'), 'healthy routed to writer site')
                hits[row['site'],row['app']] += 1
        for customer, n in (('east',101),('west',11899)):
            t = p['truths'][customer]
            require(t['total'] == sum(t['severity'].values()) == sum(t['status'].values()) == n, 'tenant population')
            require(len(t['ids']) == len(set(t['ids'])) == 10 and t['texts'][0] == f'full page marker {i}',
                    'latest ten independently observed IDs')
            group = [s for s in p['samples'] if s['customer'] == customer]
            require(len(group) == 104 and len({s['digest'] for s in group}) == 1, 'complete consistent public result')
        print(f"  phase {i} writer={leader}, {len(within)} health samples; per ingress/target")
        for site in ('a','b'):
            traffic = [s for s in p['samples'] if s['path'] == 'ingress' and s['site'] == site]
            span = max(s['finish_ms'] for s in traffic) - min(s['start_ms'] for s in traffic)
            print(f'    {site} measured ingress span {span:.1f} ms')
            for app in ('app1','app2'):
                route = f'apps_{leader}/{app}'
                server = [state(r,site,route) for r in within]
                a,b = server[0],server[-1]
                n = hits[site,leader+'-'+app]
                diffs = {f:int(b[f])-int(a[f]) for f in ('stot','lbtot','hrsp_2xx','hrsp_5xx','econ','eresp','chkdown','chkfail')}
                statuses = sorted({s['status'] for s in server})
                weights = sorted({s['weight'] for s in server})
                print(f"    {site}/{route}: {n} full pages, {statuses=} {weights=}, {diffs}")
                if i == 1:
                    transition = [r for r in records if marks['switch-0-before']['ms'] <= r['ms']
                                  <= begin['ms'] + 2500]
                    last = None
                    for record in transition:
                        sample = state(record,site,route)
                        key = sample['status'],sample['check_health']
                        if key != last:
                            print(f"      {record['ms']-begin['ms']:+.0f} ms relative to pages: "
                                  f"{key}, preceding check {sample['check_status']} HTTP {sample['check_code']}")
                            last = key
    journal = []
    for i, cut in enumerate(d['switches']):
        require(all(f'switch-{i}-{t}' in marks for t in ('before','after','reconciled')), 'switch observations')
        audit_actions(cut, journal)
    print(f"  {len(records)} complete two-site state observations; "
          f"median inter-sample gap {median(b['ms']-a['ms'] for a,b in zip(records,records[1:])):.0f} ms")


def originals(directory):
    for i in (1,2):
        old = json.loads(gzip.decompress((directory/f'2026-12-03-ha-page-slot{i}.json.gz').read_bytes()))
        require(old['harness'] == 'c7134d7303f23629339fa7362cf82bd2256ccb0f', 'original source')
        phase = old['phases'][1]
        require(phase['writer'] == 'b', 'original B phase')
        for site in ('a','b'):
            rows = [s for s in phase['samples'] if s['site'] == site]
            slots = Counter(s['app'] for s in rows if s['path'] == 'ingress')
            print(f"original slot {i} site {site}: {len(rows)} requests, sum of HTTP times "
                  f"{sum(s['ms'] for s in rows)/1000:.3f}s, ingress destinations {dict(slots)}")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--original-dir', type=Path, help='Directory with the two original placement archives')
    args = parser.parse_args()
    if args.original_dir:
        originals(args.original_dir)
    for i in (1,2):
        audit(RESULTS / f'2026-12-03-ha-page-diagnostics-slot{i}.json.gz', i)
