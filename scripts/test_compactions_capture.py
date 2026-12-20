import tempfile
import unittest

from compactions_capture import CompactionsCapture


def key(number):
    return f"ms106-v1/test/compactions/{number:020}.compactions"


class CaptureTest(unittest.TestCase):
    def test_contiguous_and_gap(self):
        with tempfile.TemporaryDirectory() as root:
            capture = CompactionsCapture(root)
            capture(key(1), b"a")
            self.assertTrue(capture.result()["complete"])
            capture(key(3), b"b")
            self.assertFalse(capture.result()["complete"])

    def test_duplicate_and_capacity_fail_closed(self):
        with tempfile.TemporaryDirectory() as root:
            capture = CompactionsCapture(root, max_files=1, max_bytes=1)
            capture(key(1), b"a")
            with self.assertRaises(ValueError):
                capture(key(1), b"a")
            self.assertFalse(capture.result()["complete"])
        with tempfile.TemporaryDirectory() as root:
            capture = CompactionsCapture(root, max_bytes=1)
            with self.assertRaises(ValueError):
                capture(key(1), b"ab")
            self.assertFalse(capture.result()["complete"])

    def test_unexpected_key_fails_closed(self):
        with tempfile.TemporaryDirectory() as root:
            capture = CompactionsCapture(root)
            with self.assertRaises(ValueError):
                capture("../compactions/../file", b"a")
            self.assertFalse(capture.result()["complete"])


if __name__ == "__main__":
    unittest.main()
