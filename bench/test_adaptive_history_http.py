"""Offline checks for the two real HTTP arms and the equal-time oracle."""
import ast
from pathlib import Path
import tempfile
import unittest

if __package__:
    from . import adaptive_history_http as trial
else:
    import adaptive_history_http as trial


class AdaptiveHTTPTests(unittest.TestCase):
    def test_exact_product_exports_compile_distinct_admin_and_tenant_sql(self):
        with tempfile.TemporaryDirectory() as temp:
            lab = Path(temp)
            _, predicates = trial.prepare(lab)
            self.assertNotEqual(predicates['admin'], predicates['acme'])
            self.assertIn("customer=ANY(ARRAY['acme'])", predicates['acme'])
            flat, indexed = lab / 'shipped', lab / 'projected'
            files = [p.relative_to(flat) for p in flat.rglob('*') if p.is_file()]
            changed = [p for p in files if (flat / p).read_bytes() != (indexed / p).read_bytes()]
            self.assertEqual(changed, [trial.http.BACKEND])
            original = (flat / trial.http.BACKEND).read_text()
            self.assertRaises(ValueError, trial.substitute, original.replace(trial.FLAT_SELECT, ''))
            self.assertRaises(ValueError, trial.substitute, original.replace(trial.PAGING, 'fetch_differently()'))
            trial.configure(lab)
            factory = ast.parse((lab / 'lab_app.py').read_text())
            self.assertTrue(any(isinstance(n, ast.ImportFrom) and n.module == 'alerta.fastpath'
                                and n.names[0].name == 'create_app' for n in ast.walk(factory)))
            self.assertIn('ALLOW_READONLY = False', (lab / 'conf.py').read_text())

    def setUp(self):
        self.records = [
            dict(resource='first', value='0', id='null', customer='acme', text='missing'),
            dict(resource='a', value='1', id='shared', customer='acme', text='one'),
            dict(resource='b', value='1', id='shared', customer='acme', text='two'),
            dict(resource='c', value='2', id='late', customer='acme', text='three'),
        ]
        times = [None, '2100', '2100', '2000']
        self.pool = {trial.row_key(row): row for row in self.records}
        self.reference = [(*trial.row_key(row), t) for row, t in zip(self.records, times)]

    def check_page(self, arm, rows, offset=0):
        return trial.tie_page(arm, self.reference, self.pool,
                              dict(status='ok', total=len(rows), history=rows), 'acme', offset, len(rows))

    def test_flat_allows_both_tie_orders_and_adaptive_uses_exact_position(self):
        null, first, second, _ = self.records
        self.check_page('shipped', [null, second])
        self.check_page('projected', [null, first])
        self.check_page('projected', [second], offset=2)
        with self.assertRaises(ValueError):
            self.check_page('projected', [null, second])
        with self.assertRaises(ValueError):
            self.check_page('shipped', [second, null])

    def test_duplicate_altered_and_foreign_events_fail(self):
        null, first, _, _ = self.records
        for rows in ([null, null], [null, {**first, 'text': 'changed'}]):
            with self.assertRaises(ValueError):
                self.check_page('shipped', rows)
        self.records[1]['customer'] = 'other'
        with self.assertRaises(ValueError):
            self.check_page('shipped', [null, first])
