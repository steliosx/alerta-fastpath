"""A full body with 100 real history entries and 128 KiB raw sender data per possible winner."""
from hashlib import sha256
import json
from statistics import median

from run import CANDIDATE, PREVIOUS, must, req, server, stats


def measure(lab, env, uri, rig, cursor, keys, cases):
    cursor.execute("""
        WITH payload AS (
          SELECT string_agg(md5(i::text),'') AS raw FROM generate_series(1,4096) n(i)
        ), events AS (
          SELECT array_agg(
            row(md5(i::text),'WideHistory','major','open','test',
                repeat(md5(('history'||i)::text),9),'action',
                timestamp '2025-01-01' + i*interval '1 minute','operator',60)::history
            ORDER BY i) AS entries FROM generate_series(1,100) n(i)
        )
        UPDATE alerts SET raw_data=payload.raw,history=events.entries
        FROM payload,events WHERE resource IN ('recent','tie-1','tie-2')
    """)
    must(cursor.rowcount == 3, 'unexpected wide row count')
    keys_seen = {}
    visits = []
    expected_rows = {('previous', False): 0, ('previous', True): 2, ('candidate', True): 1}
    orders = list(expected_rows)
    for order in (orders, list(reversed(orders))):
        for arm, flag in order:
            with server(lab, env, uri, rig, arm, flag) as port:
                readings = {}
                for name in ('latest-receipt', 'ambiguous-equal-receipt'):
                    role, identifier, eligible = cases[name]
                    times = []
                    for repeat in range(9):
                        if repeat == 1:
                            cursor.execute('SELECT pg_stat_statements_reset()')
                        status, body, elapsed = req(port, keys[role], 'GET', '/alert/' + identifier)
                        alert = body['alert']
                        must(status == 200 and alert['id'] in eligible and alert['customer'] == role,
                             'wide identity or visibility')
                        must(len(alert['history']) == 100 and len(alert['rawData']) == 131072, 'wide body')
                        canonical = json.dumps(body, sort_keys=True, separators=(',', ':')).encode()
                        digest = sha256(canonical).hexdigest()
                        must(keys_seen.setdefault(name, digest) == digest, 'wide full response differs')
                        if repeat:
                            times.append(elapsed)
                    methods = stats(cursor)
                    rows = methods.get('probe', {}).get('rows_per_call', 0)
                    expect = expected_rows[arm, flag] if name == 'ambiguous-equal-receipt' else int(flag)
                    must(rows == expect, f'{name}: unexpected {arm} flag={flag} rows={rows} vs {expect}')
                    readings[name] = dict(ms=times, median_ms=round(median(times), 2),
                                          sha256=digest, canonical_bytes=len(canonical), sql=methods)
                visits.append(dict(arm=arm, enabled=flag, detail=readings))
    return dict(previous=PREVIOUS, candidate=CANDIDATE, visits=visits)
