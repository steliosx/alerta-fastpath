"""Client fixture for separating queue visibility from authenticated exact-count refresh."""
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
from time import monotonic, sleep


class Display:
    def __init__(self):
        self.lock=Lock()
        self.current={}
        self.values={}

    def select(self,tab,role,cut):
        with self.lock:
            previous=self.current.get(tab)
            if previous is None or previous[:2]!=(role,cut):
                self.current[tab]=(role,cut,1+previous[2] if previous else 1)
                self.values.pop((tab,'badge'),None)
                self.values.pop((tab,'rows'),None)
            return self.current[tab]

    def apply(self,tab,kind,identity,value):
        with self.lock:
            active=self.current[tab]
            accepted=(identity==active)
            if accepted:
                self.values[tab,kind]=(identity,value)
            return dict(active=active,accepted=accepted)


def proof(port,tokens,targets,check_count):
    display=Display()
    tab=1
    who='quiet'
    original=display.select(tab,who,'full')
    size=check_count(port,tokens[tab],targets[who,'full'],'full')
    first=display.apply(tab,'badge',original,size)
    earlier=display.select(tab,who,'earlier')
    invalid_cut=display.apply(tab,'badge',original,size)
    assert (tab,'badge') not in display.values
    present=display.select(tab,who,'full')
    invalid_generation=display.apply(tab,'badge',original,size)
    assert (tab,'badge') not in display.values
    latest=check_count(port,tokens[tab],targets[who,'full'],'full')
    good=display.apply(tab,'badge',present,latest)
    assert first['accepted'] and good['accepted'] and not invalid_cut['accepted'] and not invalid_generation['accepted']
    return dict(original=original,earlier=earlier,present=present,first=first,wrong_cut=invalid_cut,
                wrong_generation=invalid_generation,current=good,bytes=[size,latest])


def load(api, port,tokens,targets,cur,mode):
    rate=96
    display=Display()
    cur.execute('SELECT pg_stat_statements_reset()')
    origin=monotonic()+.06
    clock=lambda:round((monotonic()-origin)*1000,3)
    row_tasks={}
    badge_tasks={}
    all_offers=[]
    def badge(tab,ident):
        role,cut,_=ident
        begin=clock()
        size=api['count'](port,tokens[tab],targets[role,cut],cut)
        result=display.apply(tab,'badge',ident,size)
        return dict(start=begin,finish=clock(),bytes=size,identity=ident,gate=result)

    def rows(tab,ident,also_count):
        role,cut,_=ident
        begin=clock()
        digest,size=api['queue'](port,tokens[tab],targets[role,cut],cut)
        gate=display.apply(tab,'rows',ident,digest)
        result=dict(start=begin,visible=clock(),identity=ident,bytes=size,digest=digest,gate=gate)
        if also_count:
            result['badge']=badge(tab,ident)
        result['finish']=clock()
        return result

    with ThreadPoolExecutor(8) as clients:
        for wave in range(24):
            for tab,offset in enumerate(api['offsets']):
                due=wave*8/rate+offset
                sleep(max(0,origin+due-monotonic()))
                role='large' if tab%2==0 else 'quiet'
                cut='earlier' if (wave//8+tab)%2==0 else 'full'
                ident=display.select(tab,role,cut)
                counted=mode!='rows' and (wave+tab)%8==0
                f=row_tasks.get(tab)
                row_busy=f is not None and not f.done()
                f=None if row_busy else clients.submit(rows,tab,ident,mode=='eighth' and counted)
                if f is not None:
                    row_tasks[tab]=f
                b=None
                reason='not_due'
                if counted and mode=='eighth':
                    reason='row_busy' if row_busy else 'with_row'
                if counted and mode=='detached':
                    badge_tasks={key:job for key,job in badge_tasks.items() if not job.done()}
                    if (tab,role,cut) in badge_tasks:
                        reason='same_filter_pending'
                    elif len(badge_tasks)>=2:
                        reason='badge_cap'
                    else:
                        reason='independent'
                        b=clients.submit(badge,tab,ident)
                        badge_tasks[tab,role,cut]=b
                all_offers.append((dict(tab=tab,wave=wave,role=role,cut=cut,identity=ident,due=round(due*1000,3),
                                        planned_count=counted,badge_policy=reason),f,b))
        samples=[]
        for record,f,b in all_offers:
            record['row']=f.result() if f else None
            row=record['row']
            record['badge']=b.result() if b else row.pop('badge',None) if row else None
            samples.append(record)
    cur.execute('SELECT query,calls FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())')
    statements=dict(queue=0,counts=0,full=0)
    for query,num in cur.fetchall():
        sql=' '.join(query.split())
        if sql.startswith('WITH first_page_counts AS'):
            statements['full']+=num
        elif sql.startswith('SELECT id, resource, event, environment, severity, status, service, customer, duplicate_count AS'):
            statements['queue']+=num
        elif 'GROUP BY severity, status' in sql and 'SUM(n)' in sql:
            statements['counts']+=num
    assert statements==dict(queue=sum(s['row'] is not None for s in samples),counts=sum(s['badge'] is not None for s in samples),full=0)
    return dict(mode=mode,rate=rate,samples=samples,sql=statements)
