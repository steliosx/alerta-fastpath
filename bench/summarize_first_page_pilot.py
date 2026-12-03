"""Recheck the archived first-page and full desk-pilot observations."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path


def summarize(page, desk):
    assert page['application'] == desk['application'] == '8a3dc6ee93218a8cb7a207516fdb227d637d58c6'
    assert page['application_tree'] == desk['application_tree']
    assert page['wheel_sha256'] == desk['wheel']
    assert page['harness'] == desk['driver'] and desk['consistent_first_page']
    contracts = page['static_response_sha256']
    assert len(contracts) == 39
    assert len(set(page['profiles'])) == 4
    reads = {}
    for name, profile in page['profiles'].items():
        served = profile['served']
        assert served['wheel_sha256'] == page['wheel_sha256']
        assert len(served['files']) == 4 and all(len(digest)==64 for digest in served['files'].values())
        paths = profile['statements']
        assert paths.keys() == contracts.keys()
        total = Counter()
        for events in paths.values():
            total.update(events)
        flags = served['options']
        one = flags['FASTPATH_CONSISTENT_FIRST_PAGE']
        suffix = '_paired' if flags['FASTPATH_PAIRED_COUNTS'] else '_ordinary'
        expected = {'separate_counts'+suffix: 21 if one else 39, 'separate_rows': 21 if one else 39}
        if one:
            expected['combined'+suffix] = 18
        assert total == expected, (name, total, expected)
        for case in ('transfer','closure'):
            check=profile['concurrent'][case]
            assert check['inflight_rows_count_total']==([1,1,1] if one else [0,1,0])
            assert (check['east_open_after'],check['newly_matching_scope'],check['foreign_point_status'])==(0,1,404)
        reads[name]=dict(total)
    hooks = page['profiles']['both']['site_deferred']
    assert (hooks['distinct_receipts'],hooks['post_response_consumer_reads'],hooks['persisted_parents'],
            hooks['final_duplicate_count'],hooks['foreign_point_status']) == (2,2,1,1,404)
    essential = page['essential_receivers']
    assert (essential['notifications'],essential['foreign_deliveries'],essential['invalid_batch_writes'],
            essential['partial_batch_writes'],essential['replay_duplicate_count']) == (105,0,0,1,1)
    assert len(desk['profiles'])==5
    combined_pages, standalone_counts, prior_counts = 0,0,0
    for item in desk['profiles']:
        paths = item['executed_statements']
        assert (item['sender_receipts'],item['sender_parents']) == (24,12)
        assert item['before']['responses'] == item['after']['responses'] == 30
        if item['options']:
            assert paths['combined_paired']==paths['paired']==30
            combined_pages += paths['combined_paired']
            standalone_counts += paths['paired']
        else:
            assert paths['ordinary']==60
            prior_counts += paths['ordinary']
    for point in ('before','after'):
        assert len({p[point]['digest'] for p in desk['profiles']})==1
    assert len({p['filtered_digest'] for p in desk['profiles']})==1
    return {'contracts':len(contracts),'static_http_responses':len(contracts)*len(reads),'page_statement_calls':reads,
            'mutation_requests':2*len(reads), 'authenticated_tls_notifications':essential['notifications'],
            'desk_legacy_responses':sum(p['before']['responses']+p['after']['responses'] for p in desk['profiles']),
            'desk_filtered_responses':sum(p['filtered_reads'] for p in desk['profiles']),
            'desk_receiver_receipts':sum(p['sender_receipts'] for p in desk['profiles']),
            'desk_combined_page_calls':combined_pages,'desk_count_only_paired_calls':standalone_counts,
            'desk_separate_ordinary_calls':prior_counts,'application':page['application'],
            'wheel_sha256':page['wheel_sha256']}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('page',type=Path)
    parser.add_argument('desk',type=Path)
    args=parser.parse_args()
    if not __debug__:
        raise RuntimeError('Use a Python interpreter with assertions enabled')
    page,desk = (json.loads(path.read_bytes()) for path in (args.page,args.desk))
    result=summarize(page,desk)
    result['raw_sha256']=[sha256(path.read_bytes()).hexdigest() for path in (args.page,args.desk)]
    print(json.dumps(result,sort_keys=True,indent=2))
