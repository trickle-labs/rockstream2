import unittest
from unittest.mock import patch
from native_ms140_supervisor import Supervisor


class ChannelTest(unittest.TestCase):
    def test_priority_and_custody(self):
        owner = Supervisor(('a', 'b', 'c'))
        a, b, c = owner.channels
        with self.assertRaises(ValueError):
            a.submit(0, 0, 'grant 1 1 3')
        with self.assertRaises(ValueError):
            a.submit(0, 0, 'pull', 'x\nquit')
        with patch('native_ms140_supervisor.time.monotonic', return_value=10):
            for channel in (c, b, a):
                channel.submit(0, 1, 'register')
            self.assertEqual(owner.turn(str), 0)
            self.assertEqual(a.receive(), 'app 0 a 0 1 register')
            a.submit(1, 0, 'status')
            self.assertEqual(owner.turn(str), 1)
            with self.assertRaises(RuntimeError):
                b.submit(1, 0, 'status')
            self.assertEqual(owner.turn(str), 2)
            self.assertEqual(owner.turn(str), 0)
            self.assertEqual(a.receive(), 'app 0 a 1 0 status')
        with patch('native_ms140_supervisor.time.monotonic', return_value=12):
            with self.assertRaises(TimeoutError):
                b.receive()
            self.assertIsNone(owner.turn(str))
            c.submit(0, 1, 'register')
