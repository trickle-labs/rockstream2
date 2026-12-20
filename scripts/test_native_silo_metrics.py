"""Small independent checks for proxy accounting without starting a server."""
import threading
import unittest

from native_silo import Bucket


class Metrics(unittest.TestCase):
    def test_operation_status_and_payloads(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.operations = {}
        replies = iter([(200, [], b"abcd"), (403, [], b"no"), None])
        bucket._exchange = lambda *_: next(replies)
        bucket.exchange("GET", "/bucket?list-type=2", {}, b"")
        bucket.exchange("POST", "/bucket?delete", {}, b"abc")
        bucket.exchange("PUT", "/bucket/key", {}, b"12345")
        self.assertEqual(bucket.operations["LIST"], {
            "requests": 1, "request_bytes": 0, "response_bytes": 4,
            "success": 1, "failed": 0, "lost": 0,
        })
        self.assertEqual(bucket.operations["MULTI_DELETE"], {
            "requests": 1, "request_bytes": 3, "response_bytes": 2,
            "success": 0, "failed": 1, "lost": 0,
        })
        self.assertEqual(bucket.operations["PUT"], {
            "requests": 1, "request_bytes": 5, "response_bytes": 0,
            "success": 0, "failed": 0, "lost": 1,
        })

    def test_upstream_exception_counts_lost(self):
        bucket = Bucket.__new__(Bucket)
        bucket.lock = threading.Lock()
        bucket.operations = {}

        def fail(*_):
            raise ConnectionError("upstream lost")

        bucket._exchange = fail
        with self.assertRaises(ConnectionError):
            bucket.exchange("GET", "/bucket/key", {}, b"")
        self.assertEqual(bucket.operations["GET"]["lost"], 1)
        self.assertEqual(bucket.operations["GET"]["success"], 0)
        self.assertEqual(bucket.operations["GET"]["failed"], 0)


if __name__ == "__main__":
    unittest.main()
