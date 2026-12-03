"""Obtain an exact client and two-member action ledger on each disposable switchover."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.client import HTTPException
import time

from ha_capacity import Attempt, elapsed
from ha_topology import USER, http


@dataclass
class JournalAttempt(Attempt):
    reads: list = field(default_factory=list)


def observe(lab, key, item, zero, timeout):
    """One authenticated GET via this operator's original writer-routed ingress."""
    start = elapsed(zero)
    try:
        status, doc, app = http(lab.ports[item.desk, 'desk'], 'GET', '/alert/'+item.id,
                                auth='Key '+key, timeout=timeout)
    except (OSError, HTTPException) as exc:
        return dict(start_ms=start, end_ms=elapsed(zero), status=None, app=None, error=type(exc).__name__, exact=False)
    alert = (doc or {}).get('alert') or {}
    history = [{k: h.get(k) for k in ('id','type','status','text','user','updateTime')}
               for h in alert.get('history', [])]
    matches = [h for h in history if (h['id'], h['type'], h['status'], h['text'], h['user']) ==
               (item.id, 'ack', 'ack', 'desk-'+item.id, USER) and h['updateTime']]
    seed = [h for h in history if (h['id'],h['type'],h['status'],h['text'],h['user']) ==
            (item.id,'status','open','seed','fixture')]
    exact = (status == 200 and alert.get('id') == item.id and alert.get('customer') == 'west' and
             alert.get('status') == 'ack' and len(history) == 2 and len(matches) == len(seed) == 1)
    return dict(start_ms=start,end_ms=elapsed(zero),status=status,app=app,id=alert.get('id'),
                customer=alert.get('customer'),state=alert.get('status'),history=history,exact=exact)


def journal_ack(lab, site, key, ident, zero):
    item = JournalAttempt(ident, site, elapsed(zero))
    start = time.monotonic()
    try:
        code, doc, item.put_app = http(lab.ports[site,'desk'],'PUT','/alert/'+ident+'/action',
                                       {'action':'ack','text':'desk-'+ident},'Key '+key,lab.args.desk_timeout)
        item.put_status = code
        item.accepted = code == 200 and doc == {'status':'ok'}
    except (OSError, HTTPException) as exc:
        item.transport_error = type(exc).__name__
    item.put_ms = elapsed(start)
    read = observe(lab, key, item, zero, lab.args.desk_timeout)
    item.reads.append(read)
    item.get_status, item.get_app, item.confirmed = read['status'], read['app'], read['exact']
    item.total_ms = elapsed(start)
    return item


def retries(lab, key, attempts, following, zero):
    def retry(item):
        # After Patroni confirms the new writer and both ingresses have reported a successful
        # action, observe unsettled operators' original IDs through their own writer endpoint.
        records = []
        deadline = time.monotonic() + 6
        for delay in (0, .25, .75, 1.5):
            time.sleep(delay)
            remaining = deadline - time.monotonic()
            if remaining <= .01:
                break
            record = observe(lab, key, item, zero, min(1.5, remaining))
            records.append(record)
            if record['exact'] and (record['app'] or '').startswith(following+'-'):
                break
        return item.id, records
    with ThreadPoolExecutor(max_workers=4) as readers:
        return dict(readers.map(retry,[a for a in attempts if not a.confirmed]))


def denied_control(lab, key, leader, site, ident):
    marker = 'denied-'+ident
    code,doc,worker = http(lab.ports[site,'desk'],'PUT','/alert/'+ident+'/action',
                            {'action':'ack','text':marker},'Key '+key,lab.args.desk_timeout)
    read,body,app = http(lab.ports[site,'desk'],'GET','/alert/'+ident,auth='Key '+key,timeout=lab.args.desk_timeout)
    assert code == read == 404 and 'alert' not in (body or {}) and (doc or {}).get('status') == 'error'
    assert all((s or '').startswith(leader+'-') for s in (worker,app))
    return dict(id=ident,marker=marker,client='west',owner='east',site=site,writer=leader,
                put_status=code,get_status=read,put_app=worker,get_app=app)
