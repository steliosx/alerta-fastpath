"""Reconcile all browser samples, row identities and both authenticated PostgreSQL desks."""
from collections import defaultdict
import gzip
import json
import math
from pathlib import Path
from statistics import median

root = Path(__file__).resolve().parents[1] / 'results' / '2026-12-03-keyed-console'
hashes = {'old':'51aa939e91e2862495445e011c651c6551ecab18599888314dba267af72e51f1',
          'new':'c7e7390cb29b077b85431790c8735d0242458e4b16370178a54f4d7528690d1f'}
quantiles = defaultdict(list)
for arm, expected_hash in hashes.items():
    for order in ('forward', 'reverse'):
        with gzip.open(root / f'{arm}-{order}.json.gz', 'rt') as f:
            records = json.load(f)
        assert records['js_sha256'] == expected_hash and len(records['runs']) == 2
        for run in records['runs']:
            assert [cell['size'] for cell in run] == [10, 25, 100]
            for cell in run:
                size = cell['size']
                assert len(cell['times']) == len(cell['renders']) == len(cell['replaced']) == 60
                assert all(0 <= t <= end for t, end in zip(cell['times'], cell['renders']))
                assert cell['replaced'] == [size if arm == 'old' else 0] * 60
                assert cell['retainedFocus'] == (0 if arm == 'old' else 60)
                assert cell['retainedAfterMove'] == cell['focusAfterMove'] == (arm == 'new')
                data = sorted(cell['renders'])
                quantiles[arm,size].append([median(data),data[math.ceil(.95*len(data))-1]])
print('arm\trows\tmedian_range_ms\tp95_range_ms')
for (arm, size), data in sorted(quantiles.items()):
    q50, q95 = zip(*data)
    print(f'{arm}\t{size}\t{min(q50):.2f}-{max(q50):.2f}\t{min(q95):.2f}-{max(q95):.2f}')
for name in ('control-browser-route', 'keyed-browser-route', 'keyed-browser-recovery', 'keyed-browser-locked'):
    data = json.loads((root / (name + '.json')).read_text())
    assert data['working_tree'] is False and data['rows'] == 1000 and data['postgres'].endswith('18.6')
    if name.endswith('route'):
        assert sorted(r['browser_rtt_ms'] for r in data['scenarios']) == [0,50]
        for s in data['scenarios']:
            assert s['action_writes'] == 1 and s['hidden_refreshes'] == 0 and len(s['first_ten_visible_ms']) == 2
    else:
        assert data['target_ack_history_entries'] == data['persisted_ack_rows'] == data['unchanged_foreign_decoys'] == 1
        assert data['colleague_reconciled']
        if name.endswith('locked'):
            assert data['durable_receipts'] == {'completed':3,'rejected':1}
            assert data['fresh_read_while_original_blocked'] == 'open'
            assert data['stale_click']['same_rejection_after_reopen']
            assert data['tenant_transfer']['transfer_retry'] == 409
        else:
            assert data['superseded_search_overwrites'] == 0 and data['pre_action_response_preserved_retry_guard']
            assert data['failed_reconciliation_kept_ack_disabled']
print('Validated 1,440 timed updates and four real PostgreSQL/browser runs.')
