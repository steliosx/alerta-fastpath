"""Test that sender backlog counts events held in a batch until the complete response."""
import unittest

from audit_sustained_sender import backlog_trace


class BacklogTraceTest(unittest.TestCase):
    def test_batched_finish_and_simultaneous_new_offer(self):
        self.assertEqual(backlog_trace([0, 1, 2, 5], [5, 5, 5, 8]),
                         [(0, 1), (1, 2), (2, 3), (5, 1), (8, 0)])

    def test_unresolved_offer_rejected(self):
        with self.assertRaisesRegex(ValueError, 'offered/finished mismatch'):
            backlog_trace([1, 2], [3])

    def test_completion_without_an_offer_rejected(self):
        with self.assertRaisesRegex(ValueError, 'completion before offer'):
            backlog_trace([2], [1])


if __name__ == '__main__':
    unittest.main()
