"""Opt-in streaming/DDL fixture. FASTPATH_MIGRATION_LAB=1 and FASTPATH_PG_BINDIR are required."""
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import psycopg2


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'scripts/indexed-history-migration.py'
NAMES = ['fastpath_history_peak_100_v1_all', 'fastpath_history_peak_100_v1_customer']


@unittest.skipUnless(os.getenv('FASTPATH_MIGRATION_LAB') == '1', 'private PostgreSQL fixture')
class HistoryMigrationDrill(unittest.TestCase):
    def setUp(self):
        self.bin = Path(os.environ['FASTPATH_PG_BINDIR'])
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.manifest = self.root / 'primary.json'
        self.envs = []
        for site in ('primary', 'standby'):
            sock = self.root / f'{site}-socket'
            sock.mkdir(mode=0o700)
            self.envs.append({**os.environ, 'PGHOST': str(sock), 'PGPORT': '5444', 'PGUSER': 'postgres',
                              'PGDATABASE': 'postgres', 'PGAPPNAME': 'history_fixture'})
        self.pgtool('initdb', '-D', self.root / 'primary', '-U', 'postgres', '-A', 'trust', '--no-locale')
        self.start('primary')
        self.db = self.connect(0)
        self.db.autocommit = True
        with self.db.cursor() as c:
            c.execute('CREATE SCHEMA desk')
            c.execute('SET search_path TO desk')
            c.execute((ROOT / 'alerta/sql/schema.sql').read_text())
            c.execute("INSERT INTO alerts (id, resource, event) VALUES ('one', 'server', 'disk')")
        self.pgtool('pg_basebackup', '-D', self.root / 'standby', '-R', '--wal-method=stream',
                    '--checkpoint=fast', env=self.envs[0])
        self.start('standby')
        self.replica = self.connect(1)
        self.replica.autocommit = True
        self.wait_for(lambda: self.scalar(self.replica, "SELECT EXISTS (SELECT 1 FROM pg_stat_wal_receiver WHERE status='streaming')"))

    def connect(self, node):
        env = self.envs[node]
        conn = psycopg2.connect(host=env['PGHOST'], port=env['PGPORT'], user='postgres', dbname='postgres')
        self.addCleanup(conn.close)
        return conn

    def pgtool(self, name, *args, env=None):
        subprocess.run([self.bin / name, *args], env=env, capture_output=True, check=True, timeout=45)

    def start(self, name):
        opts = f"-c listen_addresses='' -k '{self.root}/{name}-socket' -p 5444"
        self.pgtool('pg_ctl', '-D', self.root / name, '-l', self.root / f'{name}.log', '-o', opts, '-w', 'start')
        self.addCleanup(self.stop, name)

    def stop(self, name):
        if (self.root / name / 'postmaster.pid').exists():
            self.pgtool('pg_ctl', '-D', self.root / name, '-m', 'fast', '-w', 'stop')

    @staticmethod
    def scalar(conn, stmt):
        with conn.cursor() as cur:
            cur.execute(stmt)
            return cur.fetchone()[0]

    def wait_for(self, predicate):
        end = time.monotonic() + 15
        while time.monotonic() < end:
            if predicate():
                return
            time.sleep(.1)
        self.fail('Timed out waiting for private replication or index build state')

    def invoke(self, mode='install', node=0, role=None, error=None):
        cmd = [sys.executable, SCRIPT, mode, '--schema', 'desk']
        if role:
            cmd += ['--manifest', self.manifest, '--role', role]
        result = subprocess.run(cmd, env=self.envs[node], text=True, capture_output=True, timeout=30)
        if error:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr)
        else:
            self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def test_interruption_resume_and_promotion(self):
        fsql = (ROOT / 'alerta/sql/indexed_history.sql').read_text().split('-- migration step\n')[1]
        self.invoke(node=1, error='writable primary')
        with self.db.cursor() as c:
            c.execute("CREATE FUNCTION fastpath_history_peak_100_v1(history[]) RETURNS timestamp[] LANGUAGE sql IMMUTABLE RETURN ARRAY['epoch'::timestamp]")
        self.invoke(error='differs from the shipped parsed definition')
        with self.db.cursor() as c:
            self.assertIsNotNone(self.scalar(self.db, "SELECT fastpath_history_peak_100_v1(NULL)"))
            c.execute('DROP FUNCTION fastpath_history_peak_100_v1(history[])')
            c.execute(fsql)
            c.execute(f'CREATE INDEX {NAMES[0]} ON alerts (event)')
        self.invoke(error='differs from the shipped index definition')
        with self.db.cursor() as c:
            self.assertIsNotNone(self.scalar(self.db, f"SELECT to_regclass('{NAMES[0]}')"))
            c.execute(f'DROP INDEX {NAMES[0]}')
        self.scalar(self.replica, 'SELECT pg_wal_replay_pause()')
        self.wait_for(lambda: self.scalar(self.replica, "SELECT pg_get_wal_replay_pause_state()='paused'"))

        # A transaction with a pre-existing write delays the real concurrent build.
        # Cancel only the installer PID in the disposable cluster at that exact phase.
        blocker = self.connect(0)
        with blocker.cursor() as b:
            b.execute("UPDATE desk.alerts SET resource='updated' WHERE id='one'")
        env = {**self.envs[0], 'PGAPPNAME': 'history_interrupted'}
        with subprocess.Popen([sys.executable, SCRIPT, 'install', '--schema', 'desk'], env=env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as proc:
            try:
                waiting = """SELECT p.pid FROM pg_stat_progress_create_index p JOIN pg_stat_activity a USING(pid)
                               WHERE a.application_name='history_interrupted' AND p.relid='alerts'::regclass
                                 AND p.phase='waiting for writers before build'"""
                self.wait_for(lambda: self.scalar(self.db, f'SELECT EXISTS ({waiting})'))
                self.assertTrue(self.scalar(self.db, f'SELECT pg_cancel_backend(({waiting}))'))
                _, err = proc.communicate(timeout=10)
                self.assertNotEqual(proc.returncode, 0, err)
            finally:
                blocker.rollback()
                if proc.poll() is None:
                    proc.terminate()
        self.assertFalse(self.scalar(self.db, f"SELECT indisvalid FROM pg_index WHERE indexrelid='{NAMES[0]}'::regclass"))
        self.invoke(error='expected definition but is invalid/unready')
        with self.db.cursor() as c:
            c.execute(f'DROP INDEX CONCURRENTLY {NAMES[0]}')
        self.manifest.write_text(self.invoke())
        with self.db.cursor() as c:
            preserved = self.scalar(self.db, f"SELECT '{NAMES[0]}'::regclass::oid")
            c.execute(f'DROP INDEX CONCURRENTLY {NAMES[1]}')
        self.manifest.write_text(self.invoke())
        self.assertEqual(self.scalar(self.db, f"SELECT '{NAMES[0]}'::regclass::oid"), preserved)
        self.assertEqual(json.loads(self.invoke())['indexes'], json.loads(self.manifest.read_text())['indexes'])
        self.invoke('verify', role='primary')
        self.invoke('verify', role='standby', error='role differs')
        # A lagging standby must fail even when its previous schema objects look valid.
        self.invoke('verify', node=1, role='standby', error='differs')
        self.scalar(self.replica, 'SELECT pg_wal_replay_resume()')
        lsn = json.loads(self.manifest.read_text())['primary_lsn']
        self.wait_for(lambda: self.scalar(self.replica, f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn"))
        self.invoke('verify', node=1, role='standby')
        # Also reject an unreplayed fence with all catalog objects present.
        wrong = json.loads(self.manifest.read_text())
        wrong['primary_lsn'] = 'FFFF/FFFFFFFF'
        real = self.manifest.read_text()
        self.manifest.write_text(json.dumps(wrong))
        self.invoke('verify', node=1, role='standby', error='replayed the fence')
        wrong = json.loads(real)
        wrong['primary_timeline'] += 1
        self.manifest.write_text(json.dumps(wrong))
        self.invoke('verify', node=1, role='standby', error='recorded timeline')
        self.manifest.write_text(real)
        self.stop('primary')
        self.pgtool('pg_ctl', '-D', self.root / 'standby', '-w', 'promote')
        self.assertFalse(self.scalar(self.replica, 'SELECT pg_is_in_recovery()'))
        self.invoke('verify', node=1, role='primary')
        self.invoke('verify', node=1, role='standby', error='role differs')
        print('Verified PG', self.scalar(self.replica, 'SHOW server_version'),
              'wrong definitions preserved; concurrent build canceled and recovered; partial build resumed;',
              'replica lag and timeline refusal; verified streaming catch-up and promotion.', flush=True)
