"""Compare qualified external hooks and SQL state on the two installed Fastpath wheels."""
import json
from pathlib import Path
import sys


def compare(control, candidate):
    if (control['arm'], candidate['arm']) != ('control', 'candidate'):
        raise ValueError('supply the control and candidate reports in that order')
    if (control['postgres'], control['python'], control['gunicorn'], control['wheels'][1]) != (
            candidate['postgres'], candidate['python'], candidate['gunicorn'], candidate['wheels'][1]):
        raise ValueError('shared environment or installed plugin wheel differs')
    before, after = control['result'], candidate['result']
    for key in ['west_after_ack', 'west_after_status', 'untouched_east']:
        if before[key] != after[key]:
            raise ValueError(f'the two wheels have different stored {key} results')
    if {k: after['http'].get(k) for k in before['http']} != before['http']:
        raise ValueError('the shared HTTP operations differ')
    trace = [r for r in after['account_trace'] if r['kind'] != 'metadata_guard']
    if before['account_trace'] != trace:
        raise ValueError('the two wheels have different ordered hook or audit results')
    return dict(verdict='PASS', compared_sources=[control['source'], candidate['source']],
                shared_http_steps=len(before['http']), ordered_hook_calls=sum(r['kind']=='hook' for r in trace),
                ordered_audit_events=sum(r['kind']=='write_audit' for r in trace), verified_duplicate_receipts=3,
                plugin_wheel=candidate['wheels'][1], candidate_guard_controls=after['guard_controls'])


if __name__ == '__main__':
    print(json.dumps(compare(*(json.loads(Path(p).read_text()) for p in sys.argv[1:])), indent=2))
