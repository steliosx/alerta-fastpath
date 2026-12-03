import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
from unittest import TestCase, mock

from bench import operator_shift_soak as soak


def args(**overrides):
    return SimpleNamespace(**dict(dict(seconds=60,desk_seconds=3,intake_seconds=6,ack_every=3,
                                       checkpoint_seconds=15,max_requests=20000),**overrides))


class SoakTests(TestCase):
    def test_schedules_count_real_requests_including_readbacks(self):
        self.assertEqual(soak.limits(args()), (7,94))
        self.assertEqual(soak.limits(args(seconds=28800,desk_seconds=20,intake_seconds=120,ack_every=15)), (96,4032))
        for bad in (args(seconds=28801), args(seconds=30,desk_seconds=120), args(max_requests=93),
                    args(desk_seconds=1), args(seconds=28800)):
            with self.assertRaises(ValueError):
                soak.limits(bad)

    def test_journal_is_exclusive_and_partial_until_final_record(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'run.jsonl'
            journal=soak.Journal(path)
            try:
                journal.add('requested',requested_s=60)
                journal.add('window',responses=9)
                with self.assertRaises(FileExistsError):
                    soak.Journal(path)
                partial=[json.loads(s) for s in path.read_text().splitlines()]
                self.assertEqual([r['status'] for r in partial], ['partial','partial'])
                journal.add('complete',verified=True)
            finally:
                journal.file.close()
            rows=[json.loads(s) for s in path.read_text().splitlines()]
            self.assertEqual([r['seq'] for r in rows], [0,1,2])
            self.assertEqual(rows[-1]['status'],'complete')
            self.assertEqual(path.stat().st_mode & 0o777,0o600)

    def test_latency_and_slope_use_elapsed_observations(self):
        self.assertIsNone(soak.latency([1.0,2.0])['p95_ms'])
        self.assertEqual(soak.latency(list(range(1,21)))['p95_ms'],19)
        samples=[{'at_s':0,'worker_rss_kib':1024},{'at_s':1800,'worker_rss_kib':2048},
                 {'at_s':3600,'worker_rss_kib':3072}]
        self.assertEqual(soak.memory_trend(samples)['ols_mib_per_hour'],2.0)
        self.assertIsNone(soak.memory_trend(samples[:1]))

    def test_paced_clients_skip_elapsed_slots_without_a_catchup_burst(self):
        clock = [0.0]
        seen = []
        def wait(_, due):
            clock[0] = max(clock[0], due)
            return False
        def work(slot):
            seen.append(slot)
            clock[0] += 4.5 if slot == 0 else .1
        with mock.patch.object(soak, 'elapsed_clock', side_effect=lambda: clock[0]), \
             mock.patch.object(soak, 'wait_until', side_effect=wait):
            state = soak.State(0, {}, args(), Event())
            state.end = 10.0
            state.paced('west', 2, work)
        self.assertEqual(seen, [0, 3, 4])
        self.assertEqual(state.completed_slots['west'], 3)

    def test_transport_failure_does_not_journal_sensitive_exception_text(self):
        state = soak.State(0, {}, args(), Event())
        def fail(_):
            raise RuntimeError('credential must never appear in evidence')
        state.paced('intake', 6, fail)
        self.assertEqual(state.error, 'RuntimeError')
        self.assertTrue(state.stop.is_set())

    def test_foreign_queue_and_duplicate_ack_fail(self):
        state=soak.State(0,{},args(),Event())
        with mock.patch.object(state,'call',return_value={'alerts':[{'customer':'west'}]}):
            with self.assertRaisesRegex(soak.Failure,'scope'):
                state.desk('east',0)
        ident=soak.row_id(1)
        def do(_,phase,*unused):
            if phase.endswith('_queue'):
                return {'alerts':[{'customer':'west'}]}
            return {'alert':{'id':ident,'customer':'west','status':'ack'}}
        with mock.patch.object(state,'call',side_effect=do):
            state.desk('west',0)
            with self.assertRaisesRegex(soak.Failure,'repeated_target'):
                state.desk('west',0)

    def test_each_duplicate_requires_an_independent_readback(self):
        state=soak.State(0,{},args(),Event())
        counters=dict(ordinary=-1,generic=-1)
        latest={}
        def fake(_,phase,method,path,payload=None):
            name=phase.split('_')[0]
            if method == 'POST':
                counters[name]+=1
                n=counters[name]
                receipt=payload['id'] if name=='ordinary' else soak.stable_id('g'+str(n))
                ident=latest[name]['id'] if name in latest else receipt
                latest[name]={'id':ident,'customer':'west','resource':'soak-'+name,
                              'lastReceiveId':receipt,'duplicateCount':n,'repeat':bool(n)}
            return {'alert':latest[name]}
        with mock.patch.object(state,'call',side_effect=fake):
            state.intake(0)
            state.intake(1)
            self.assertEqual([len(f['receipts']) for f in state.flows.values()],[2,2])
        def wrong(*a,**kw):
            result=fake(*a,**kw)
            if a[2]=='GET':
                return {'alert':dict(result['alert'], duplicateCount=90)}
            return result
        with mock.patch.object(state,'call',side_effect=wrong),self.assertRaisesRegex(soak.Failure,'count_mismatch'):
            state.intake(2)

    def test_reconcile_refuses_an_extra_ack_or_changed_foreign_control(self):
        state=soak.State(0,{},args(),Event())
        state.acked={soak.row_id(1)}
        for name in state.flows:
            state.flows[name]={'id':name,'last':name+'1','receipts':{name+'0',name+'1'}}
        fixture=[]
        for i in range(1,26):
            fixture.append('|'.join([soak.row_id(i),'east' if 1<i<=13 else 'west',
                    'ack' if i==1 else 'open','0','2' if i==1 else '1','1' if i==1 else '0']))
        packets='\n'.join(f'soak-{n}|{n}|{n}1|west|1' for n in state.flows)
        def sql(_,q):
            return packets if "event='SoakIngest'" in q else '\n'.join(fixture)
        self.assertEqual(soak.reconcile(sql,state,1)['verified_ack_targets'],1)
        for index,bad in [(0,fixture[0][:-1]+'2'),(1,fixture[1].replace('|open','|ack'))]:
            orig=fixture[index]
            fixture[index]=bad
            with self.assertRaisesRegex(soak.Failure,'ack_history'):
                soak.reconcile(sql,state,1)
            fixture[index]=orig
