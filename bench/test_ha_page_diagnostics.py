import csv
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from ha_page_diagnostics import FIELDS, SERVERS, add_socket, decode_servers, reconcile_rows


class DiagnosticTest(unittest.TestCase):
    def test_readonly_socket_is_the_only_extra_configuration(self):
        with TemporaryDirectory() as root:
            path = Path(root) / 'h.cfg'
            path.write_text('global\n    nbthread 1\ndefaults\n    timeout connect 2s\n')
            add_socket(path, Path(root) / 'a.sock')
            lines = path.read_text().splitlines()
            self.assertEqual(lines[1], f'    stats socket {root}/a.sock mode 600 level user')
            self.assertEqual(lines[:1]+lines[2:], ['global', '    nbthread 1', 'defaults', '    timeout connect 2s'])

    def test_reads_each_backend_health_and_counters(self):
        raw = StringIO()
        w = csv.writer(raw)
        w.writerow(['# pxname','svname', *FIELDS])
        for backend, server in sorted(SERVERS):
            w.writerow([backend,server,*['UP' if f == 'status' else '0' for f in FIELDS]])
        decoded = decode_servers(raw.getvalue())
        self.assertEqual(set(decoded), {f'{a}/{b}' for a,b in SERVERS})
        self.assertEqual(dict(zip(FIELDS, decoded['apps_b/app2']))['status'], 'UP')
        with self.assertRaises(ValueError):
            decode_servers('pxname,svname,status\n')

    def test_accepted_write_with_failed_readback_and_untouched_controls(self):
        original = dict(id='a', type='status', text='seed', user='fixture', status='open')
        ack = dict(id='a', type='ack', text='desk-a', user='operator', status='ack')
        before = {'a':['west','open',[original]], 'skip':['east','open',[]]}
        current = dict(before, a=['west','ack',[original,ack]])
        entry = SimpleNamespace(id='a', put_status=200, accepted=True, get_status=503, confirmed=False)
        check = reconcile_rows(before, current, [entry], 'operator')
        self.assertTrue(check['valid'])
        self.assertEqual(check['attempts'][0]['classification'], 'applied_once')
        self.assertEqual(check['controls_before_sha256'], check['controls_after_sha256'])
        for rows in (before, dict(current,a=['west','ack',[original,ack,ack]]),
                     dict(current,skip=['east','closed',[]]), dict(current,a=['west','ack',[original,dict(ack,user='wrong')]])):
            self.assertFalse(reconcile_rows(before, rows, [entry], 'operator')['valid'])


if __name__ == '__main__':
    unittest.main()
