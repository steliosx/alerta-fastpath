"""Exercise dispatch and drain without an HTTP service, database or production mutation."""

from threading import Event
import time
import unittest
from unittest.mock import patch

import audit_wan_sender_flush as audit
import wan_sender_flush as sender


class AvailableSlotTest(unittest.TestCase):
    def scheduled(self, count, interval, fake_service):
        with patch.object(sender, 'N', count), patch.dict(sender.RATES_MS, {'test': interval}), \
             patch.object(sender, 'send', side_effect=fake_service), patch.object(sender, 'urgent', return_value=[]):
            events, batches, urgent = sender.schedule(None, None, None, 'test', 'available')
        audit.audit_reservations(events, batches)
        self.assertEqual(urgent, [])
        self.assertEqual([i for b in batches for i in b['offered']], list(range(count)))
        return events, batches

    def test_sparse_offers_leave_as_singletons(self):
        def service(_lab, _site, _prefix, origin, ids, ready, why):
            return dict(offered=ids, ready=ready, reason=why, finish=sender.stamp(origin))

        _, batches = self.scheduled(4, 25, service)
        self.assertEqual([(b['offered'], b['reason']) for b in batches],
                         [([i], 'immediate') for i in range(4)])

    def test_completion_wakes_dispatch_after_last_offer(self):
        first_pair = Event()

        def service(_lab, _site, _prefix, origin, ids, ready, why):
            if ids[0] <= 1:
                if ids == [1]:
                    first_pair.set()
                if not first_pair.wait(1):
                    raise ValueError('second slot was not used')
                # Hold the two synthetic HTTP slots past the final offer.
                time.sleep(.14)
            return dict(offered=ids, ready=ready, reason=why, finish=sender.stamp(origin))

        events, batches = self.scheduled(11, 6, service)
        self.assertEqual([b['offered'] for b in batches], [[0], [1], [2, 3, 4, 5], [6, 7, 8, 9], [10]])
        self.assertEqual([e['reserved_at_arrival'] for e in events], [0, 1] + [2] * 9)
        # The last small pending group also flushes directly upon a slot release.
        self.assertEqual(batches[-1]['reason'], 'slot_released')
        batches[2]['offered'].reverse()
        with self.assertRaisesRegex(ValueError, 'FIFO'):
            audit.audit_reservations(events, batches)


if __name__ == '__main__':
    unittest.main()
