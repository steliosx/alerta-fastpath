"""No services. Check real query capture and the matched experiment's design."""
from collections import Counter
from pathlib import Path
import tempfile
import unittest

if __package__:
    from . import ack_http_100k as trial
else:
    import ack_http_100k as trial


class AckHTTPTest(unittest.TestCase):
    def test_sparse_export_matches_the_qualified_sql_exactly(self):
        with tempfile.TemporaryDirectory() as root:
            temp = Path(root)
            product = temp / 'product'
            product.mkdir()
            # A single source snapshot is enough for the capture module and its backend import.
            import subprocess, tarfile
            archive = temp / 'test.tar'
            with archive.open('wb') as stream:
                subprocess.run(['git', '-C', trial.ROOT, 'archive', trial.PRODUCT, 'alerta'], check=True, stdout=stream)
            with tarfile.open(archive) as file:
                file.extractall(product, filter='data')
            trial.sparse_source(product, temp/'disposable')

    def test_each_treatment_receives_once_per_row_and_each_arm_leads_equally(self):
        for rows in (1000, 100000):
            groups, visits = trial.schedule(rows, 24)
            all_ids = [i for group in groups.values() for i in group]
            self.assertEqual(len(set(all_ids)), 52)
            self.assertTrue(all(0<n <= rows for n in all_ids))
            for case in trial.CASES:
                measured = [(n, order) for label, n, order, ok in visits if label == case and ok]
                self.assertEqual(len(measured), 24)
                self.assertEqual(Counter(order[0] for _, order in measured), Counter({a:8 for a in trial.ARMS}))
                self.assertTrue(all(set(order) == set(trial.ARMS) for _, order in measured))

    def test_server_counters_classify_emitted_sql_and_omit_the_statistics_query(self):
        actual = trial.captured(trial.ROOT)
        self.assertEqual(trial.bucket(actual['guard']), 'metadata_guard')
        self.assertEqual(trial.bucket(actual['tag_update']), 'metadata_tag_write')
        self.assertEqual(trial.bucket(actual['attr_update']), 'metadata_attribute_write')
        self.assertIsNone(trial.bucket('SELECT query FROM pg_stat_statements'))
