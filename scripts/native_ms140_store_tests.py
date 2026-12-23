"""Pure checks that version tracking includes successful and ambiguous PUTs."""
import threading
import unittest
from unittest.mock import patch
from native_silo import Bucket, BYTE_STOP, OBJECT_STOP


class StoreTests(unittest.TestCase):
    def test_successor_shares_requests_and_reserves_old_inventory(self):
        for inventory in ({str(i): 1 for i in range(OBJECT_STOP - 1)}, {'big': BYTE_STOP - 1}):
            with patch.object(Bucket, 'start'), patch.object(Bucket, 'stop') as stop, \
                    patch('native_silo.request', return_value=(200, {}, b'', None)) as sent:
                old = Bucket(9000)
                old.fault = None
                old.objects.update(inventory)
                self.assertTrue(old.request_budget.product_request())
                new = Bucket(9000, predecessor=old)
                stop.assert_called_once()
                self.assertIs(new.request_budget, old.request_budget)
                self.assertEqual(new.request_budget.stats()['total'], 3)
                with self.assertRaisesRegex(AssertionError, 'fixture containment stop'):
                    new._exchange('PUT', f'/{new.name}/new', {}, b'x')
                self.assertEqual(sent.call_count, 2)
                self.assertEqual(new.inventory_snapshot(), {})
                self.assertEqual(old.inventory_snapshot(), inventory)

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


    def traced_bucket(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.deadline = None
        bucket.unresolved_puts = set()
        bucket.counts = {'containment_stops': 0}
        bucket.operations = {}
        bucket.operations_by_class = {}
        bucket.operations_inflight = 0
        bucket.objects = {'wal/one': 5, 'compacted/two': 8}
        bucket.marker = b'"delivery_sequence":2,'
        bucket.marker_puts = []
        bucket.compactions_capture = None
        bucket.error = None
        bucket.trace_mutations = True
        bucket.mutation_events = []
        bucket.mutation_bytes = 0
        bucket.mutation_truncated = False
        bucket.mutation_context = threading.local()
        return bucket

    def test_transport_failure_stops_new_requests(self):
        bucket = self.traced_bucket()
        bucket.transport_failure_events = []
        bucket.transport_failures = {}
        bucket.transport_failure_total = 0
        bucket.transport_failure("delivery_failure", "PUT")
        bucket._exchange = lambda *args: self.fail("request forwarded after transport failure")
        with self.assertRaisesRegex(AssertionError, "transport failure"):
            bucket.exchange("PUT", "/bucket/wal/one", {}, b"new", charged=True)

    def test_mutations_record_keys_sizes_status_and_ambiguity(self):
        bucket = self.traced_bucket()
        def exchange(method, path, headers, body):
            if method == 'PUT':
                bucket.objects['wal/one'] = len(body)
            if method == 'POST':
                bucket.objects.pop('wal/one')
                bucket.objects.pop('compacted/two')
            return (200, {}, b'private response')
        bucket._exchange = exchange
        bucket.exchange('PUT', '/bucket/wal/one', {}, b'"delivery_sequence":2,secret', charged=True)
        bucket.exchange('POST', '/bucket?delete', {},
                        b'<Delete><Object><Key>wal/one</Key></Object><Object><Key>compacted/two</Key></Object></Delete>',
                        charged=True)
        def lost(*args):
            bucket.mutation_context.submitted = True
            raise OSError('unknown outcome')
        bucket._exchange = lost
        with self.assertRaises(OSError):
            bucket.exchange('DELETE', '/bucket/wal/three', {}, b'', charged=True)
        put, multi, delete = bucket.mutation_events
        self.assertEqual((put['method'], put['keys'], put['before'], put['after'], put['marker'], put['status']),
                         ('PUT', ['wal/one'], {'wal/one': 5}, {'wal/one': 28}, True, 200))
        self.assertEqual((multi['method'], multi['keys'], multi['status'], multi['outcome']),
                         ('MULTI_DELETE', ['wal/one', 'compacted/two'], 200, 'response'))
        self.assertEqual((delete['keys'], delete['status'], delete['outcome']), (['wal/three'], None, 'ambiguous'))
        bucket.mutation_delivery(False)
        self.assertEqual(delete['delivery'], 'failed')
        self.assertTrue(all(e['ended_ns'] >= e['started_ns'] for e in bucket.mutation_events))
        self.assertNotIn('secret', repr(bucket.mutation_events))
        self.assertNotIn('private response', repr(bucket.mutation_events))

    def test_bounds_fail_before_mutation_and_incomplete_is_recorded(self):
        bucket = self.traced_bucket()
        bucket._exchange = lambda *args: self.fail('mutation forwarded')
        with self.assertRaisesRegex(AssertionError, 'invalid mutation inventory'):
            bucket.exchange('POST', '/bucket?delete', {}, b'<bad/>', charged=True)
        self.assertEqual(bucket.mutation_events[0]['outcome'], 'invalid')
        event = bucket.mutation_start('POST', '/bucket?delete', b'<Delete>', incomplete=True)
        bucket.mutation_end(event, None)
        self.assertEqual((event['keys'], event['outcome']), ([], 'incomplete'))
        def unavailable(*args):
            bucket.mutation_context.submitted = True
            return 503, {}, b''
        bucket._exchange = unavailable
        bucket.exchange('PUT', '/bucket/wal/one', {}, b'x', charged=True)
        self.assertEqual((bucket.mutation_events[-1]['status'], bucket.mutation_events[-1]['outcome']), (503, 'ambiguous'))
        bucket.mutation_bytes = 4 * 1024 * 1024
        with self.assertRaisesRegex(AssertionError, 'capacity'):
            bucket.exchange('PUT', '/bucket/wal/one', {}, b'x', charged=True)
        self.assertTrue(bucket.mutation_truncated)


if __name__ == '__main__':
    unittest.main()
