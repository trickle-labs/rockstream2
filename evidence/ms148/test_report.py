"""Phase A component trace controls. No live campaign or client inputs."""
from hashlib import sha256
from pathlib import Path
import unittest

from report import reduce_trace


class ComponentTrace(unittest.TestCase):
    trace = Path(__file__).with_name('component.txt').read_text(encoding='ascii')

    def test_recorded(self):
        self.assertEqual(sha256(self.trace.encode('ascii')).hexdigest(),
                         'c4c0446bf94f524725b4f3bee346bbb5ba824348972eb5deb49faa320f41d41c')
        self.assertEqual(reduce_trace(self.trace)['admitted_updates'],
                         {32: 2006, 256: 1950, 1024: 1758})

    def test_reject_missing_duplicate_reordered_or_unfunded_evidence(self):
        lines = self.trace.splitlines(keepends=True)
        for i, line in enumerate(lines):
            with self.subTest(line=i), self.assertRaises(ValueError):
                reduce_trace(''.join(lines[:i] + lines[i + 1:]))
            with self.subTest(duplicate=i), self.assertRaises(ValueError):
                reduce_trace(''.join(lines[:i] + [line] + lines[i:]))
        for before, after in [
            (lines[3] + lines[4], lines[4] + lines[3]),
            ('tx=1758', 'tx=1759'), ('left=1010', 'left=1012'),
            ('1,2,4,6,7', '1,2,3,6,7'), ('0,0,1024', '0,0,1023'),
            ('fresh=7160', 'fresh=8192'), ('verify_only=7511871', 'verify_only=1'),
            ('verify_only=7511871', 'verify_only=2000000001'),
            ('component complete', 'component complete\nextra'),
            ('component complete', 'x' * 4097),
        ]:
            self.assertIn(before, self.trace)
            with self.subTest(mutation=before), self.assertRaises(ValueError):
                reduce_trace(self.trace.replace(before, after, 1))
