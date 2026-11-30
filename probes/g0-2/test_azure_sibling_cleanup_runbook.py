import copy
import datetime as dt
import hashlib
import unittest
from unittest.mock import Mock

import azure_sibling_cleanup_runbook as sibling
from test_watchdog_schedule import LEASE, RUN, fixture, stamp

NOW = dt.datetime(2026, 11, 30, 15, tzinfo=dt.timezone.utc)
EMPTY = b'<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>'


class SiblingCleanupTests(unittest.TestCase):
    def setUp(self):
        config, _ = fixture(NOW)
        self.registration = {"config": config, "deadline": stamp(NOW - dt.timedelta(minutes=10))}
        self.finalizer = {"starts": stamp(NOW + dt.timedelta(minutes=30))}
        self.config = {"account": config["account"], "sibling": "rockstream-g02-control-" + RUN.replace("-", "")[:8],
                       "lease_sha256": hashlib.sha256(LEASE.encode()).hexdigest(),
                       "starts": stamp(NOW - dt.timedelta(minutes=1)), "expires": stamp(NOW + dt.timedelta(minutes=5))}

    def test_renderer_binds_exact_sibling_without_exposing_lease(self):
        source = sibling.render(self.registration, self.finalizer, stamp(NOW), stamp(NOW + dt.timedelta(minutes=5)), LEASE)
        self.assertNotIn(LEASE, source)
        self.assertIn(self.config["sibling"], source)
        compile(source, "<test>", "exec")
        for changed in (stamp(NOW - dt.timedelta(minutes=20)), stamp(NOW + dt.timedelta(minutes=29))):
            with self.assertRaises(ValueError):
                sibling.render(self.registration, self.finalizer, changed, stamp(NOW + dt.timedelta(minutes=5)), LEASE)

    def test_cleanup_requires_empty_listing_and_verifies_typed_absence(self):
        transport = Mock(side_effect=[(200, None, 'h', b''), (200, None, 'l', EMPTY),
                                      (202, None, 'd', b''), (404, 'ContainerNotFound', 'v', b'')])
        sleep = Mock()
        result = sibling.run(self.config, lambda: NOW, LEASE, 'token', transport, sleep)
        self.assertEqual(result['result'], 'sibling_absence_observed')
        self.assertEqual([call.args[2] for call in transport.call_args_list], ['HEAD', 'GET', 'DELETE', 'HEAD'])
        self.assertEqual(transport.call_args_list[2].kwargs['lease'], LEASE)
        sleep.assert_called_once_with(30)

    def test_refuses_unknown_or_nonempty_state_before_delete(self):
        for listing in (b'<EnumerationResults><Blobs><Blob/></Blobs><NextMarker/></EnumerationResults>',
                        b'<EnumerationResults><Blobs/><NextMarker>next</NextMarker></EnumerationResults>',
                        b'<EnumerationResults><Blobs/><NextMarker><bad/></NextMarker></EnumerationResults>',
                        b'<!DOCTYPE x><EnumerationResults/>', '<!DOCTYPE x><EnumerationResults/>'.encode('utf-16'),
                        b'<broken>'):
            transport = Mock(side_effect=[(200, None, 'h', b''), (200, None, 'l', listing)])
            with self.subTest(listing=listing), self.assertRaises((ValueError, sibling.ET.ParseError)):
                sibling.run(self.config, lambda: NOW, LEASE, 'token', transport, Mock())
            self.assertEqual(transport.call_count, 2)
        for changes in ({'lease_sha256': '0' * 64}, {'expires': stamp(NOW)}):
            config = {**self.config, **changes}
            transport = Mock()
            with self.assertRaises(ValueError):
                sibling.run(config, lambda: NOW, LEASE, 'token', transport, Mock())
            transport.assert_not_called()

    def test_wrong_lease_and_generic_404_are_inconclusive(self):
        transport = Mock(return_value=(412, None, 'h', b''))
        with self.assertRaises(ValueError):
            sibling.run(self.config, lambda: NOW, LEASE, 'token', transport, Mock())
        self.assertEqual(transport.call_count, 1)
        transport = Mock(side_effect=[(200, None, 'h', b''), (200, None, 'l', EMPTY),
                                      (202, None, 'd', b''), (404, 'BlobNotFound', 'v', b'')])
        with self.assertRaises(ValueError):
            sibling.run(self.config, lambda: NOW, LEASE, 'token', transport, Mock())


if __name__ == '__main__':
    unittest.main()
