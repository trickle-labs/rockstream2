import subprocess
import unittest
from unittest.mock import Mock

from azure_recovery_smoke import run


class RecoverySmokeTest(unittest.TestCase):
    def test_three_separate_processes_share_exact_prefix(self):
        execute = Mock(return_value=subprocess.CompletedProcess([], 0))
        self.assertEqual(run('binary', execute=execute), 0)
        args = [call.args[0] for call in execute.call_args_list]
        self.assertEqual([arg[1] for arg in args], ['write', 'read', 'cleanup'])
        self.assertEqual(len({arg[2] for arg in args}), 1)
        self.assertTrue(all(call.kwargs['timeout'] == 120 for call in execute.call_args_list))

    def test_failed_or_timed_out_write_never_starts_cleanup(self):
        for failure in (subprocess.CompletedProcess([], 1), subprocess.TimeoutExpired('binary', 120)):
            execute = Mock(side_effect=[failure])
            self.assertEqual(run('binary', execute=execute), 1)
            self.assertEqual(execute.call_count, 1)

    def test_failed_read_never_starts_cleanup(self):
        execute = Mock(side_effect=[subprocess.CompletedProcess([], 0), subprocess.CompletedProcess([], 1)])
        self.assertEqual(run('binary', execute=execute), 1)
        self.assertEqual(execute.call_count, 2)


if __name__ == '__main__':
    unittest.main()
