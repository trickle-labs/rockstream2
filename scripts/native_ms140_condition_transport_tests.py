"""Offline controls for the bounded prepared-host pipe transport."""
import io
import signal
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from native_condition_transport import exchange


class TransportTests(unittest.TestCase):
    def child(self, reply):
        return SimpleNamespace(stdin=io.StringIO(), stdout=io.StringIO(reply))

    def test_exact_line_and_byte_accounting(self):
        child = self.child('{"x":"é"}\n')
        size = len('{"x":"é"}\n'.encode())
        value, sent, received = exchange(child, 'pull test', 1, size)
        self.assertEqual((value, sent, received), ({'x': 'é'}, 10, size))
        self.assertEqual(child.stdin.getvalue(), 'pull test\n')
        self.assertEqual(signal.getitimer(signal.ITIMER_REAL), (0.0, 0.0))

    def test_one_byte_over_and_incomplete_before_json(self):
        for reply, limit in [('{"x":"é"}\n', len('{"x":"é"}\n'.encode()) - 1),
                             ('{"x":0}', 12), ('', 12), ('x' * 32 + '\n', 16)]:
            with self.subTest(reply=reply, limit=limit):
                with patch('native_condition_transport.json.loads') as decode:
                    with self.assertRaises(ConnectionError):
                        exchange(self.child(reply), 'pull test', 1, limit)
                    decode.assert_not_called()

    def test_malformed_json_and_timer_restored(self):
        handler = signal.getsignal(signal.SIGALRM)
        with self.assertRaises(ValueError):
            exchange(self.child('not JSON\n'), 'pull test', 1, 20)
        self.assertEqual(signal.getsignal(signal.SIGALRM), handler)
        self.assertEqual(signal.getitimer(signal.ITIMER_REAL), (0.0, 0.0))

    def test_real_timeout_interrupts_read(self):
        class Stalled:
            def readline(self, limit):
                time.sleep(1)
                raise AssertionError('blocking read was not interrupted')
        child = SimpleNamespace(stdin=io.StringIO(), stdout=Stalled())
        with self.assertRaises(TimeoutError):
            exchange(child, 'pull test', 0.03, 8192)
        self.assertEqual(signal.getitimer(signal.ITIMER_REAL), (0.0, 0.0))

    def test_invalid_limits_send_nothing(self):
        for command, seconds, size in [('a\nb', 1, 8192), ('a', 0, 8192),
                                       ('a', 21, 8192), ('a', 1, 8193)]:
            child = self.child('{}\n')
            with self.assertRaises(ValueError):
                exchange(child, command, seconds, size)
            self.assertEqual(child.stdin.getvalue(), '')


if __name__ == '__main__':
    unittest.main()
