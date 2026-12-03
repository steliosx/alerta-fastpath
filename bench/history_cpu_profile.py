"""Profile Python history response construction with 1,000 already-decoded PostgreSQL rows."""

import argparse
import cProfile
from datetime import datetime, timedelta, timezone
from functools import partial
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import platform
import pstats
import resource
from statistics import median
import subprocess
import sys
import tarfile
import tempfile
from time import process_time_ns
from unittest.mock import patch
from uuid import NAMESPACE_DNS, uuid5

ROOT = Path(__file__).resolve().parents[1]
BASELINE = 'cb880710ed2f52d8bc55cb03495acf52d803f66c'


def fixture(record):
    instant = datetime(2025, 11, 23, 12, 47, 32, 198765)
    ids = [str(uuid5(NAMESPACE_DNS, f'history-{i}.invalid')) for i in range(70)]
    ids += ['legacy/step/../item', 'legacy?query#fragment', 'encoded%2fpart', 'alarm-Å']
    rows = []
    for i in range(1000):
        updated = instant - timedelta(minutes=i)
        if i % 47 == 0:
            updated = updated.replace(tzinfo=timezone(timedelta(hours=-5)))
        if i % 109 == 0:
            updated = None
        rows.append(record(
            ids[i % len(ids)], 'node-' + str(i % 30), 'Filesystem', 'Production',
            'major' if i % 5 else None, 'open' if i % 3 else None, ['storage', 'ops'],
            'Filesystem', '92' if i % 13 else None, 'Capacity crossed the synthetic threshold',
            ['site-a'], {'ticket':f'case-{i % 13}', 'replicas':2}, 'monitor', updated,
            'desk' if i % 2 else None, 3600 if i % 3 else None, 'severity' if i % 5 else 'action', 'west'))
    return rows


def worker(source, profile, base_url):
    # Hard CPU and wall-time budgets are per isolated process. No sockets or DB.
    resource.setrlimit(resource.RLIMIT_CPU, (8, 9))
    os.nice(5)
    sys.path.insert(0, str(source))
    import alerta
    from flask import Flask, jsonify
    from alerta.database.backends.postgres import Backend, Record
    from alerta.models.alert import Alert
    from alerta.utils.format import AlertaJsonProvider

    if Path(alerta.__file__).resolve().parent != source / 'alerta':
        raise RuntimeError('Incorrect application import')
    app = Flask(__name__)
    app.config.update(HISTORY_LIMIT=100, BASE_URL=base_url)
    app.json = AlertaJsonProvider(app)
    rows = fixture(Record)
    db = Backend()

    def render():
        start = process_time_ns()
        history = Alert.get_history(page=1, page_size=1000)
        converted = process_time_ns()
        data = [h.serialize for h in history]
        serialized = process_time_ns()
        response = jsonify(status='ok', history=data, total=len(history)).get_data()
        end = process_time_ns()
        return response, {'db_record_to_model_ms':(converted-start)/1e6,
                          'model_serialize_ms':(serialized-converted)/1e6,
                          'jsonify_ms':(end-serialized)/1e6, 'total_ms':(end-start)/1e6}

    with (app.test_request_context('/alerts/history', base_url='https://desk.example.invalid/team/api/'),
          patch.object(db, '_fetchall', new=lambda *args, **kwargs: rows),
          patch('alerta.models.alert.db', db)):
        reference, _ = render()
        measured = []
        for _ in range(3):
            body, values = render()
            if body != reference:
                raise RuntimeError('Response bytes changed')
            measured.append(values)
        sites = {}
        if profile:
            profiler = cProfile.Profile(timer=process_time_ns, timeunit=1e-9)
            profiler.runcall(render)
            # Cumulative times overlap across sites and include profiler overhead.
            for (filename, _, name), counts in pstats.Stats(profiler).stats.items():
                if name in ('absolute_url', 'urljoin', 'from_record', 'iso8601', '_find_and_load_unlocked'):
                    key = Path(filename).name + ':' + name
                    sites[key] = {'calls': counts[1], 'profiled_cumulative_ms': round(counts[3]*1000, 3)}
        return {'wire_sha256': sha256(reference).hexdigest(), 'wire_bytes': len(reference),
                'samples': measured, 'profile_sites': sites,
                'python': platform.python_version(), 'bson_installed': importlib.util.find_spec('bson') is not None}


def archive(commit, destination):
    oid = subprocess.check_output(['git', '-C', ROOT, 'rev-parse', '--verify', f'{commit}^{{commit}}'], text=True).strip()
    destination.mkdir()
    with tempfile.TemporaryFile() as stream:
        subprocess.run(['git', '-C', ROOT, 'archive', oid, 'alerta'], stdout=stream, check=True)
        stream.seek(0)
        with tarfile.open(fileobj=stream) as bundle:
            bundle.extractall(destination, filter='data')
    return oid


def run(before, after):
    with tempfile.TemporaryDirectory(prefix='fp-history-cpu-') as tmp:
        root = Path(tmp)
        sources = {name:archive(ref, root/name) for name, ref in [('before', before), ('after', after)]}
        layouts = {}
        for base_url in ('', 'https://public.example.invalid/tenant/prefix/'):
            results = {'before': [], 'after': []}
            for index, name in enumerate(('before', 'after', 'after', 'before')):
                args = [sys.executable, '-I', '-B', __file__, '--worker', str(root/name), str(index < 2), base_url]
                result = json.loads(subprocess.check_output(args, text=True, timeout=15))
                results[name].append(result)
            digests = {r['wire_sha256'] for runs in results.values() for r in runs}
            if len(digests) != 1:
                raise RuntimeError('Source variants returned different wire bytes')
            arms = {}
            for name, runs in results.items():
                samples = [v for run in runs for v in run['samples']]
                arms[name] = {'samples': samples,
                              'median_cpu_ms': {k:median(v[k] for v in samples) for k in samples[0]},
                              'profile_sites': runs[0]['profile_sites']}
            first = results['before'][0]
            layouts['custom_base' if base_url else 'request_prefix'] = {
                'arms': arms, 'wire_sha256': first['wire_sha256'], 'wire_bytes': first['wire_bytes']}
        return {'source':sources, 'python':first['python'], 'bson_installed':first['bson_installed'],
                'rows':1000, 'timing':'process CPU, warmed, three samples per isolated process in ABBA order; '
                'synthetic decoded rows, real PostgreSQL Record mapping, RichHistory, URL resolution and Flask '
                'AlertaJsonProvider. No HTTP, database, driver parsing or concurrency.', 'layouts':layouts}


if __name__ == '__main__':
    if len(sys.argv) == 5 and sys.argv[1] == '--worker':
        print(json.dumps(worker(Path(sys.argv[2]), sys.argv[3] == 'True', sys.argv[4])))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument('--before', default=BASELINE)
        parser.add_argument('--after', default='HEAD')
        args = parser.parse_args()
        print(json.dumps(run(args.before, args.after), indent=2))
