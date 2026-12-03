from io import BytesIO
import struct
import unittest

from wire import classify, frame, row_customer


class WireTest(unittest.TestCase):
    def test_recognizes_only_the_measured_query(self):
        sql = b'''SELECT resource, customer, h.* FROM alerts, unnest(history[1:100]) h
             WHERE environment='Production' AND resource='test'
               AND (h.event='foo' OR 'foo'=ANY(correlate)) AND customer='east'
          ORDER BY update_time DESC LIMIT 3 OFFSET 0\x00'''
        self.assertEqual(classify(sql), 3)
        self.assertEqual(classify(sql.replace(b'LIMIT 3', b'LIMIT 100')), 100)
        self.assertIsNone(classify(b'SELECT * FROM alerts LIMIT 3'))
        with self.assertRaises(ValueError):
            classify(sql.replace(b'OFFSET 0', b'OFFSET 4'))

    def test_frame_counts_bytes_and_parses_tenant_after_nullable_metadata(self):
        body = struct.pack('!H', 18)
        for i in range(18):
            if i == 7:
                body += struct.pack('!i', 4) + b'east'
            else:
                body += struct.pack('!i', -1)
        packet = b'D' + struct.pack('!I', len(body) + 4) + body
        class PartialStream(BytesIO):
            def recv(self, size):
                return self.read(min(size, 3))
        tag, header, data = frame(PartialStream(packet))
        self.assertEqual(tag, b'D')
        self.assertEqual(header + data, packet)
        self.assertEqual(row_customer(data), 'east')
        self.assertEqual(row_customer(data.replace(b'east',b'west')), 'west')
        with self.assertRaises(ValueError):
            row_customer(struct.pack('!H', 16))
