"""PostgreSQL-only oracle controls. No Rockstream process or Silo."""
from copy import deepcopy
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

from native_ms148_source import (
    DELETE, VARIANTS, X, Y, base, check_frames, distinct, mapping_history, seed32,
)


from native_ms148_source_report import retained


class SourceTests(unittest.TestCase):
    def test_distinct_handoff(self):
        with tempfile.TemporaryDirectory(dir='/private/tmp') as root:
            with base.postgres(Path(root), bounded=True, timestamps=True) as (sql, _):
                seed32(sql)
                initial = int(sql("SELECT lsn-'0/0' FROM pg_create_logical_replication_slot('wfslot','pgoutput')"))
                states = [dict(cut=initial, sales=base.oracle(sql, initial)[0])]
                for statement, _ in (X, Y, DELETE):
                    cut = base.commit(sql, statement)
                    self.assertGreater(cut, states[-1]['cut'])
                    states.append(dict(cut=cut, sales=base.oracle(sql, cut)[0]))
                    if statement == Y[0]:
                        run = SimpleNamespace(sql=sql)
                        distinct(run, *states)
                        with self.assertRaises(AssertionError):
                            distinct(run, states[0], states[0], states[2])
                self.assertEqual(states[-1]['sales']['rows'], [['South', 2, '3200']])
                self.assertEqual(base.confirmed(sql), initial)

    def test_retained_wal(self):
        for variant in VARIANTS:
            with self.subTest(variant=variant), tempfile.TemporaryDirectory(dir='/private/tmp') as root:
                with base.postgres(Path(root), bounded=True, timestamps=True) as (sql, _):
                    seed32(sql)
                    sql("SELECT pg_create_logical_replication_slot('wfslot','pgoutput')")
                    events, frames = mapping_history(sql, variant)
                    parsed = check_frames(events, frames)
                    point = base.confirmed(sql)
                    oid = events[0]['catalog']['oid']
                    states = [dict(source=f'{oid}:wfslot:{point}', cut=point)]
                    states.extend(dict(lineage=dict(receipt=[t['end'], t['xid']])) for t in events)
                    row = dict(variant=variant, probe_point=point, transactions=parsed)
                    retained(row, variant, states)
                    wrong_wire = deepcopy(row)
                    wrong_wire['transactions'][1]['relation'] = ''
                    with self.assertRaises(AssertionError):
                        retained(wrong_wire, variant, states)
                    self.assertEqual(parsed[0]['relation'], parsed[2]['relation'])
                    self.assertEqual(parsed[0]['relation'] == parsed[1]['relation'], variant != 'identity')
                    self.assertEqual(events[0]['catalog'] == events[2]['catalog'], variant != 'column')
                    wrong = deepcopy(events)
                    wrong[1]['catalog']['identity'] = 'f' if variant == 'identity' else 'd'
                    with self.assertRaises(AssertionError):
                        check_frames(wrong, frames)
                    with self.assertRaises(AssertionError):
                        check_frames(events, frames[1:])
                    with self.assertRaises(AssertionError):
                        check_frames(events, frames + frames[-1:])
                    wrong = deepcopy(events)
                    wrong[1]['end'] += 1
                    with self.assertRaises(AssertionError):
                        check_frames(wrong, frames)


if __name__ == '__main__':
    unittest.main()
