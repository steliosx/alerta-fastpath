"""Compare cold Python receiver registration with database startup stubbed."""
import argparse
import io
import json
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

BASE = 'f61981bf5da353cfeb117b45bed465ac76e0bd9e'
ROOT = Path(__file__).resolve().parents[1]
CHILD = """
import json, sys, time
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, sys.argv[1])
start=time.perf_counter()
from alerta.app import custom_webhooks, db, qb
from alerta.fastpath import create_app
with patch.object(db,'init_db'), patch.object(qb,'init_app'):
    app = create_app(dict(DATABASE_URL='postgresql:///fixture', SECRET_KEY='a'*40, DATABASE_RAISE_ON_ERROR=True,
                          AUTH_REQUIRED=True, DEBUG=False, ALLOW_READONLY=False))
elapsed=1000*(time.perf_counter()-start)
with app.app_context():
    receivers = custom_webhooks.for_request() if hasattr(custom_webhooks,'for_request') else custom_webhooks.webhooks
    print(json.dumps({'receivers': sorted(receivers), 'init_ms': elapsed}))
"""


def run(repetitions):
    commits = {'legacy': BASE, 'essential': subprocess.check_output(['git','-C',str(ROOT),'rev-parse','HEAD'], text=True).strip()}
    results = {name: [] for name in commits}
    with tempfile.TemporaryDirectory() as directory:
        for name, head in commits.items():
            archive = subprocess.check_output(['git', '-C', str(ROOT), 'archive', head, 'alerta'])
            with tarfile.open(fileobj=io.BytesIO(archive)) as src:
                src.extractall(Path(directory)/name, filter='data')
        for rep in range(repetitions):
            for name in (('legacy','essential') if rep % 2 == 0 else ('essential','legacy')):
                raw = subprocess.check_output([sys.executable,'-I','-B','-c', CHILD, str(Path(directory)/name)],
                                              text=True, cwd=directory, env={'PATH':'/usr/bin:/bin'})
                sample = json.loads(raw)
                if name == 'essential' and sample['receivers'] != ['generic', 'zabbix']:
                    raise RuntimeError('Unexpected Fastpath receiver registry.')
                if name == 'legacy' and len(sample['receivers']) != 12:
                    raise RuntimeError('Expected all twelve installed upstream adapters.')
                results[name].append(sample)
    return {'commits': commits, 'repetitions': repetitions, 'results': results}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repetitions', type=int, choices=range(1, 21), default=5)
    print(json.dumps(run(parser.parse_args().repetitions)))
