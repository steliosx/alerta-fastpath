"""Drive a real Celery prefork soft deadline through the authenticated bulk API."""

from collections import Counter
from importlib.metadata import version
import json
from pathlib import Path

from bulk_worker_probe import ACTION_TIMEOUT, LOGIN, _dispatch
from pool_matrix import row_id

CONTROL = '95239cad25ee3da8224d1196393b8a29232b5793'
EVENT = 'WorkerDeadline'
NEXT = 'WorkerAfterDeadline'
NOTE = 'Synthetic time-limit ACK'
AFTER = 'Synthetic subsequent ACK'
SOFT_LIMIT = 3

# The plugin is installed only in the temporary worker import path. The trace
# records child identity even for a control that silently swallows the signal.
PLUGIN = """import os
import time
from pathlib import Path
import alerta
from billiard.exceptions import SoftTimeLimitExceeded
from alerta.plugins import PluginBase

class DelayedHook(PluginBase):
    def record(self, hook, alert, text):
        if Path(alerta.__file__).resolve().parent != Path(os.environ['LAB_DEADLINE_CHECKOUT'])/'alerta':
            raise RuntimeError('incorrect worker checkout')
        if hook == 'action' or hook == os.environ['LAB_DEADLINE_STAGE']:
            with open(os.environ['LAB_DEADLINE_TRACE'], 'a') as out:
                out.write(f'{os.getpid()} {hook} {alert.resource}\\n')
        if hook == os.environ['LAB_DEADLINE_STAGE'] and alert.resource == 'node-2':
            try:
                time.sleep(20)
            except SoftTimeLimitExceeded:
                with open(os.environ['LAB_DEADLINE_TRACE'], 'a') as out:
                    out.write(f'{os.getpid()} soft_signal {alert.resource}\\n')
                raise

    def take_action(self, alert, action, text, **kwargs):
        self.record('action', alert, text)

    def status_change(self, alert, status, text, **kwargs):
        self.record('status_after' if alert.status == 'ack' else 'status_before', alert, text)

    def pre_receive(self, alert, **kwargs):
        return alert

    def post_receive(self, alert, **kwargs):
        return None
"""


def install_probe(directory):
    directory.mkdir()
    (directory / 'deadline_hook.py').write_text(PLUGIN)
    metadata = directory / 'deadline_hook-1.dist-info'
    metadata.mkdir()
    (metadata / 'METADATA').write_text('Name: deadline-hook\nVersion: 1\n')
    (metadata / 'entry_points.txt').write_text('[alerta.plugins]\nbench_deadline = deadline_hook:DelayedHook\n')


def prepare(sql, name):
    sql(name, f"""UPDATE alerts SET
        event=CASE WHEN resource IN ('node-5','node-6') THEN '{NEXT}' ELSE '{EVENT}' END,
        customer=CASE WHEN resource IN ('node-4','node-6') THEN 'east' ELSE 'west' END,
        status='open', severity='major'
        WHERE resource IN ('node-1','node-2','node-3','node-4','node-5','node-6');
        UPDATE alerts SET history=ARRAY[ROW(id,event,severity,status,value,text,'new',create_time,'seed',timeout)::history]
        WHERE event IN ('{EVENT}','{NEXT}')""")


def rows(sql, name):
    encoded = sql(name, f"SELECT row_to_json(a) FROM alerts a WHERE event IN ('{EVENT}','{NEXT}') ORDER BY id")
    values = [json.loads(line) for line in encoded.splitlines()]
    if {entry['id'] for entry in values} != {row_id(n) for n in range(1, 7)} or len(values) != 6:
        raise RuntimeError('Unexpected fixture membership')
    return {entry['id']: entry for entry in values}


def check_effects(before, after, effects):
    for n in range(1, 7):
        initial, current = before[row_id(n)], after[row_id(n)]
        changes = effects.get(n, [])
        if not changes:
            if current != initial:
                raise RuntimeError(f'Unexpected persisted change to row {n}')
            continue
        history = current['history']
        if (current['status'] != 'ack' or current['customer'] != 'west' or history[len(changes):] != initial['history']
                or [entry['type'] for entry in history[:len(changes)]] != changes):
            raise RuntimeError(f'Unexpected persisted state or history on row {n}')
        for entry in history[:len(changes)]:
            if (entry['id'], entry['event'], entry['status'], entry['user'], entry['text'], entry['timeout']) != (
                    initial['id'], initial['event'], 'ack', LOGIN, AFTER if n == 5 else NOTE, ACTION_TIMEOUT):
                raise RuntimeError(f'Unexpected persisted actor, identity or action parameters on row {n}')


def trial(lab, source, sql, name, jobs, port, key, env, worker, stage, strict, control):
    prepare(sql, name)
    before = rows(sql, name)
    plugin = lab / 'deadline_plugin'
    if not plugin.exists():
        install_probe(plugin)
    trace = lab / f'{name}-trace'
    conf = lab / f'{name}-worker.py'
    conf.write_text(Path(env['ALERTA_SVR_CONF_FILE']).read_text() +
                    f"\nPLUGINS = ['bench_deadline']\nPLUGINS_RAISE_ON_ERROR = {strict}\n")
    worker_env = dict(env, ALERTA_SVR_CONF_FILE=str(conf), PYTHONPATH=f'{source}:{plugin}',
                      LAB_POOL_SIZE='1', LAB_DEADLINE_TRACE=str(trace), LAB_DEADLINE_CHECKOUT=str(source),
                      LAB_DEADLINE_STAGE=stage)
    with worker(lab, worker_env, source, soft_limit=SOFT_LIMIT) as parent:
        path, first = _dispatch(port, key, EVENT, NOTE, 40, expected=[row_id(i) for i in (1, 2, 3)])
        ident = path.rsplit('/', 1)[1]
        saved_state = sql(jobs, f"SELECT status FROM celery_taskmeta WHERE task_id='{ident}'")
        traceback = sql(jobs, f"SELECT traceback FROM celery_taskmeta WHERE task_id='{ident}'")
        expected_state = 'success' if control else 'failure'
        if (first['task_state'] != expected_state or saved_state.lower() != expected_state
                or (not control and 'billiard.exceptions.SoftTimeLimitExceeded: SoftTimeLimitExceeded()' not in traceback.splitlines())):
            raise RuntimeError(f'{name} wrong durable task outcome ({saved_state})')
        # The status hook can run twice. The second invocation follows a committed
        # ACK write and precedes the separate status-history write.
        full = ['status', 'ack']
        expected = {1: full}
        if control:
            expected.update({2: full, 3: full})
        elif stage == 'status_after':
            expected[2] = ['ack']
        check_effects(before, rows(sql, name), expected)
        _, recovery = _dispatch(port, key, NEXT, AFTER, 35, expected=[row_id(5)])
        if recovery['task_state'] != 'success':
            raise RuntimeError('Next task on the prefork worker failed')
        check_effects(before, rows(sql, name), {**expected, 5: full})
        events = [line.split() for line in trace.read_text().splitlines()]
        pids = {int(pid) for pid, _, _ in events}
        actions = [resource for _, hook, resource in events if hook == 'action']
        if len(pids) != 1 or parent.pid in pids:
            raise RuntimeError(f'{name} did not retain the same prefork child across both tasks')
        expected_actions = ['node-1', 'node-2', 'node-3', 'node-5'] if control else ['node-1', 'node-2', 'node-5']
        if actions != expected_actions:
            raise RuntimeError(f'{name} visited different synthetic alert IDs: {actions}')
        counts = Counter((hook, resource) for _, hook, resource in events)
        if counts[stage, 'node-2'] != 1 or counts['soft_signal', 'node-2'] != 1:
            raise RuntimeError(f'{name} expected one real billiard soft deadline inside the sleeping hook: {counts}')
    return dict(stage=stage, plugins_raise_on_error=strict, selections=3, task_state=saved_state,
                durable_cause='SoftTimeLimitExceeded' if not control else None, signal_observed_inside_hook=True,
                history_additions={f'node-{n}': expected.get(n, []) for n in range(1, 5)},
                same_prefork_child_confirmed_next_task=True, next_task_state=recovery['task_state'],
                east_controls_unchanged=2, worker_pool_size=1, soft_limit_seconds=SOFT_LIMIT,
                hard_limit_seconds=SOFT_LIMIT+12)


def deadline_experiment(lab, env, seed_key, cmd, sql, baseline, head):
    from bulk_worker import celery_worker, worker_lab
    results = []
    for i, (stage, strict, control) in enumerate((
        ('action', False, True), ('action', False, False), ('status_before', True, False), ('status_after', False, False),
    )):
        source = lab / ('baseline' if control else 'candidate')
        name = f'deadline_{i}'
        with worker_lab(lab, env, cmd, name, source, batches=(i % 2 == 1)) as (port, key, jobs, app_env):
            outcome = trial(lab, source, sql, name, jobs, port, key, app_env, celery_worker, stage, strict, control)
        results.append(dict(source=baseline if control else head, id_batches=(i % 2 == 1), observations=outcome))
    return dict(source=head, control=baseline, postgres=cmd('postgres', '--version'),
                packages={p: version(p) for p in ('celery', 'billiard', 'kombu', 'sqlalchemy', 'psycopg2')},
                worker_pool='prefork', worker_concurrency=1, results=results)
