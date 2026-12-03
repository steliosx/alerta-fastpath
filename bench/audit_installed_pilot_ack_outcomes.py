"""Audit real installed-pilot HTTP cutover attempts against both physical action ledgers."""
import argparse
from collections import Counter
from datetime import datetime
import gzip
from hashlib import md5
import json
from pathlib import Path
from uuid import UUID

from audit_installed_pilot_promotion import audit as audit_pilot


HARNESS = '7a161f49ee22f5147399308b222c04a6857481ee'
USER = 'desk@example.invalid'


def check(value, reason):
    if not value:
        raise ValueError(str(reason))


def row_id(n):
    return str(UUID(md5(f'pool-{n}'.encode(), usedforsecurity=False).hexdigest()))


def event_signature(event):
    return tuple(event.get(k) for k in ('id', 'type', 'status', 'text', 'user'))


def shape(ident, change):
    return (ident,'ack','ack','desk-'+ident,USER) if change else (ident,'status','open','seed','fixture')


def timestamp(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00')).replace(tzinfo=None)


def physical_at_fence(physical, journal):
    check(physical['physical_equal'] and physical['valid'] and physical['replay_fence'], 'physical fence')
    members = physical['members']
    check(members['a'] == members['b'], 'member histories or controls differ')
    rows = {r['id']:r for r in members['a']['attempts']}
    baseline = physical['baseline_for_targets']
    check(set(rows) == set(journal) == set(baseline), 'source of physical population')
    member = members['a']
    check(member['valid'] and len(rows) == len(member['attempts']) and member['ids_examined'] == 1604, 'physical row count')
    check(member['untouched_control_count'] == 1604-len(journal) and not member['changed_control_ids'] and
          member['controls_before_sha256'] == member['controls_after_sha256'], 'untargeted records')
    for n, tenant in ((1801,'west'),(1802,'west'),(2000,'east'),(2100,'east')):
        ident = row_id(n)
        a,b = (physical['explicit_controls'][ident][s] for s in ('a','b'))
        check(a == b and a[:2] == [tenant,'open'] and [event_signature(e) for e in a[2]] == [shape(ident,False)],
              ('untouched designated controls',n))
    for ident, attempt in journal.items():
        seeded = baseline[ident]
        proof = rows[ident]
        check(seeded[:2] == ['west','open'] and [event_signature(e) for e in seeded[2]] == [shape(ident,False)], ident)
        check((proof['accepted'],proof['confirmed'],proof['put'],proof['get']) ==
              (attempt['accepted'],attempt['confirmed'],attempt['put_status'],attempt['get_status']), ident)
        if proof['classification'] == 'untouched':
            check(not attempt['accepted'] and proof['row'] == seeded, (ident,'missing accepted'))
        else:
            tenant,status,events = proof['row']
            check(proof['classification'] == 'applied_once' and (tenant,status) == ('west','ack') and
                  events.count(seeded[2][0]) == 1 and sorted(event_signature(e) for e in events) ==
                  sorted([shape(ident,False),shape(ident,True)]), (ident,'wrong effect'))
    return rows


def read_proof(attempt, record, row):
    ident = attempt['id']
    check(record['end_ms'] >= record['start_ms'] >= attempt['sent_ms'] and
          record.get('customer') in (None,'west') and record.get('id') in (None,ident), 'scope/timing')
    if record['status'] == 200:
        check(record['id'] == ident and record['customer'] == 'west' and record['app'] in
              {'a-app1','a-app2','b-app1','b-app2'}, 'full successful read')
    exact = (record['status'] == 200 and record['state'] == 'ack' and
             sorted(event_signature(e) for e in record['history']) == sorted((shape(ident,True),shape(ident,False))))
    check(record['exact'] == exact, 'flag must agree with actual response history')
    if record['status'] == 200 and not exact:
        check(record['state'] == 'open' and [event_signature(h) for h in record['history']] == [shape(ident,False)],
              'visible unconfirmed action must match the original open alert')
    if exact:
        check(row['classification'] == 'applied_once', 'client effect lost')
        entries = {event_signature(h):h for h in row['row'][2]}
        for h in record['history']:
            check(abs((timestamp(h['updateTime'])-timestamp(entries[event_signature(h)]['update_time'])).total_seconds()) < .001,
                  ('physical history timestamp',ident))


def summarize(result):
    check(result['harness'] == HARNESS, 'unexpected harness')
    audit_pilot(result)
    journal, switches = {}, []
    for n, cut in enumerate(result['switches']):
        facts = cut['facts']
        from_site, to_site = ('a','b') if n == 0 else ('b','a')
        check((facts['from'],facts['to']) == (from_site,to_site) and facts['timeline_after'] == f'{n+2:08X}'
              and facts['patroni_http'] in (200,202), 'physical promotion')
        denied = cut['denied']
        check(denied['id'] == row_id(2000 if n == 0 else 2100) and denied['marker'] == 'denied-'+denied['id'] and
              (denied['client'],denied['owner'],denied['put_status'],denied['get_status']) == ('west','east',404,404) and
              all(denied[k].startswith(from_site+'-') for k in ('put_app','get_app')), 'explicit denied action')
        attempts = facts['samples']
        for a in attempts:
            check(a['id'] not in journal and len(a['reads']) == 1, 'one PUT and immediate GET per unique target')
            journal[a['id']] = a
        check(set(cut['retries']) == {a['id'] for a in attempts if not a['confirmed']}, 'retry coverage')
        physical = physical_at_fence(cut['physical'],journal)
        counts = Counter()
        put_codes, first_get_codes, recovery_ms, ambiguous, immediate, detail = Counter(), Counter(), {}, [], [], []
        for a in attempts:
            ident = a['id']
            counts['attempts'] += 1
            counts['accepted'] += int(a['accepted'])
            put_codes[str(a['put_status'])] += 1
            first = a['reads'][0]
            first_get_codes[str(first['status'])] += 1
            read_proof(a,first,physical[ident])
            check(a['get_status'] == first['status'] and a['get_app'] == first['app'] and a['confirmed'] == first['exact'],
                  'first client confirmation')
            if first['exact']:
                counts['immediate_exact'] += 1
                immediate.append(round(first['end_ms']-a['sent_ms'],3))
            rechecks = cut['retries'].get(ident,[])
            check(len(rechecks) <= 4, 'bounded GET retries')
            for r in rechecks:
                read_proof(a,r,physical[ident])
            matches = [r for r in rechecks if r['exact'] and r['app'].startswith(to_site+'-')]
            if matches:
                counts['recovered_read'] += 1
                recovery_ms[ident] = round(matches[0]['end_ms']-a['sent_ms'],3)
            counts[physical[ident]['classification']] += 1
            if not a['accepted']:
                counts['unaccepted_'+physical[ident]['classification']] += 1
            if a['accepted'] and not first['exact']:
                ambiguous.append(ident)
            if not first['exact']:
                detail.append(dict(id=ident,put=a['put_status'],immediate_get=first['status'],
                                   later_gets=[r['status'] for r in rechecks],recovered=ident in recovery_ms,
                                   final=physical[ident]['classification']))
        check(counts['accepted'] == cut['accepted'] and counts['immediate_exact'] == cut['confirmed'], 'HTTP summaries')
        switches.append(dict(direction=from_site+'->'+to_site,counts=dict(counts),put_codes=dict(put_codes),
                             immediate_get_codes=dict(first_get_codes),immediate_ms=immediate,
                             retry_ms=recovery_ms,accepted_without_immediate=ambiguous,unconfirmed=detail,
                             writer_ready_ms=facts['first_confirmed_from_new_primary_ms']))
    final = physical_at_fence(result['final_physical'],journal)
    check({i:r['row'] for i,r in final.items()} == {r['id']:r['row'] for r in
          result['switches'][-1]['physical']['members']['a']['attempts']},'final physical evidence')
    return dict(pool=result['pool'],round_trip_ms=result['calibration']['remote'],switches=switches)


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('files',nargs='+',type=Path)
    args = p.parse_args()
    if not __debug__:
        raise RuntimeError('The original pilot audit requires enabled assertions')
    output = [summarize(json.loads(gzip.decompress(path.read_bytes()))) for path in args.files]
    check({r['pool'] for r in output} == {'native','pgbouncer'} and len(output)==2,'two clusters')
    print(json.dumps(output,indent=2))
