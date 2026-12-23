"""Pure checks that version tracking includes successful and ambiguous PUTs."""
import threading
import unittest
from native_silo import Bucket


class StoreTests(unittest.TestCase):
    def test_put_observation_does_not_capture_payload(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.deadline = None
        bucket.unresolved_puts = set()
        bucket.counts = {'containment_stops': 0}
        bucket.operations = {}
        bucket.operations_by_class = {}
        bucket.operations_inflight = 0
        bucket.marker = b'"delivery_sequence":2,'
        bucket.marker_puts = []
        bucket.compactions_capture = None
        bucket._exchange = lambda *args: (200, {}, b'')
        bucket.exchange('PUT', '/bucket/wal/one', {}, b'prefix "delivery_sequence":2, secret', charged=True)
        def lost(*args):
            raise OSError('ambiguous')
        bucket._exchange = lost
        with self.assertRaises(OSError):
            bucket.exchange('PUT', '/bucket/compacted/two', {}, b'other', charged=True)
        self.assertEqual(bucket.marker_puts, [('wal/one', True, 200), ('compacted/two', False, None)])


if __name__ == '__main__':
    unittest.main()
