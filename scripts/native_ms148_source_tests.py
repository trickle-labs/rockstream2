"""Offline controls for the debug selectors and independent Phase B reducer."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from native_ms148_markers import check
from native_ms148_source_report import (
    DEFAULT_DAEMON, PG_SETTINGS, check_legacy, proof, reduce_case, verify_diagnosis,
)


def handoff():
    rows = []
    source = 'ms110:1:12:1:postgres:3:wfpub:4:5:6:wfslot:10'

    def emit(event, **fields):
        rows.append(dict(event=event, ns=len(rows) + 1, **fields))

    def feedback(cut):
        emit('feedback', cut=cut, slot='wfslot', active=True, confirmed=cut, positions=[cut] * 3)

    emit('ms148_source_start', case='handoff')
    emit('fixture_start', fixture_id='f', case='ms140', count=5, revision='r', binary_sha256='b',
         daemon_id=DEFAULT_DAEMON.split()[0], image=proof.SILO_IMAGE)
    emit('fixture_pin', case='ms140', source_revision='r', source_tree_sha256='t', binary_sha256='b',
         postgresql_version='180007', postgresql_settings_sha256=PG_SETTINGS, starting_inventory={})
    emit('start', mode='init', worker=1, fault='ms148-source-handoff')
    emit('gate', site='handoff-after-final-scan')
    emit('slot_initial', slot='wfslot', confirmed=10)
    sales = [[['North', 2, '3000'], ['South', 1, '700']], [['South', 3, '3700']],
             [['South', 3, '4200']], [['South', 2, '3200']]]
    states = []
    for i, bag in enumerate(sales):
        cut = 10 + i
        state = dict(cut=cut, source=source, sequence=i + 1)
        state['lineage'] = dict(state, floor=cut, mapping=1, receipt=[cut, i, [{}] if i else []],
                                images=[{}] * 32)
        for name in ('sales', 'orders', 'r2', 'r3', 'r4', 'r5'):
            state[name] = dict(cut=cut, source=source, rows=bag if name == 'sales' else [])
        states.append(state)
        if i < 3:
            emit('oracle', expected=deepcopy(state))
        if i == 1:
            emit('ms148_unconfirmed', active=False, confirmed=10, positions=[None] * 3)
            emit('gate', site='handoff-after-stream-start')
    emit('ms148_skipped_x', actual=sales[2], wrong=[['North', 2, '3500'], ['South', 1, '700']])
    emit('ms148_unconfirmed', active=True, confirmed=10, positions=[None] * 3)
    emit('gate', site='ms148-source-sent 10')
    emit('ms148_ready', cut=10)
    for state in states:
        cut = state['cut']
        if cut == 13:
            emit('oracle', expected=deepcopy(state))
        emit('gate', site=f'ms148-source-cut {cut}')
        feedback(cut)
        emit('ms148_selected', cold=False, actual=dict(state, epoch=1, access={}))
    feedback(13)
    emit('ms140_store_close', truncated=False, stats=dict(
        live_count=1, live_bytes=128, peak_count=2, peak_bytes=256,
        request_budget=dict(total=12, product=10, control=2, cleanup=1, refused=0)))
    emit('silo_stop', returncode=0)
    emit('silo_teardown', removed=True)
    emit('silo_network_teardown', removed=True)
    emit('cleanup_verified', fixture_id='f')
    emit('ms148_source_complete', case='handoff')
    return rows


class SourceTests(unittest.TestCase):
    def test_schedule(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'trace'

            def check_rows(rows):
                path.write_text(''.join(json.dumps(r) + '\n' for r in rows))
                return reduce_case(path, 'handoff', 'r', 't', 'b', DEFAULT_DAEMON)

            rows = handoff()
            self.assertEqual(check_rows(rows)['result']['cuts'], [10, 11, 12, 13])
            for i, row in enumerate(rows):
                with self.subTest(missing=i), self.assertRaises((AssertionError, ValueError, KeyError)):
                    check_rows(rows[:i] + rows[i + 1:])
            for event, fields in (
                ('feedback', dict(slot='wrong')), ('start', dict(fault='manual')),
                ('feedback', dict(confirmed=11)), ('ms148_unconfirmed', dict(positions=[10] * 3)),
                ('ms148_skipped_x', dict(actual=[])), ('ms148_selected', dict(cold=True)),
                ('ms140_store_close', dict(truncated=True)), ('fixture_pin', dict(source_revision='stale')),
                ('cleanup_verified', dict(fixture_id='other')),
            ):
                bad = deepcopy(rows)
                next(r for r in bad if r['event'] == event).update(fields)
                with self.subTest(event=event), self.assertRaises(AssertionError):
                    check_rows(bad)
            for alias in [dict(event='ms148_feedback1'),
                          dict(event='start', mode='feedback1', worker=2, fault=None)]:
                bad = deepcopy(rows)
                i = next(i for i, r in enumerate(bad) if r['event'] == 'feedback' and r['cut'] == 11)
                bad[i] = dict(alias, ns=bad[i]['ns'])
                with self.subTest(alias=alias), self.assertRaises(AssertionError):
                    check_rows(bad)
            bad = deepcopy(rows)
            next(r for r in bad if r['event'] == 'ms148_selected')['actual']['lineage']['receipt'][0] += 1
            with self.assertRaises(AssertionError):
                check_rows(bad)
            i = next(i for i, r in enumerate(rows) if r['event'] == 'feedback')
            with self.assertRaises(AssertionError):
                check_rows(rows[:i] + rows[i:i+1] + rows[i:])
            rows[i], rows[i + 1] = rows[i + 1], rows[i]
            rows[i]['ns'], rows[i + 1]['ns'] = rows[i + 1]['ns'], rows[i]['ns']
            with self.assertRaises(AssertionError):
                check_rows(rows)

    def test_drain_worker_is_distinct_from_transport(self):
        state = dict.fromkeys(('sales', 'orders', 'r2', 'r3', 'r4', 'r5'), [])
        selected = dict(state, cut=10, lineage=dict(mapping=1), source='a:wfslot:b')
        rows = [dict(event='start', mode='init', fault='manual'),
                dict(event='oracle', expected=selected),
                dict(event='feedback', cut=10, active=True, slot='wfslot', confirmed=10, positions=[10]*3),
                dict(event='observed', cut=10, results=state),
                dict(event='start', mode='resume', fault=None),
                dict(event='rejected', reason='online source mapping'),
                dict(event='drain', attempts={}),
                dict(event='start', mode='drain', fault=None),
                dict(event='start', mode='inspect-stale', fault=None),
                dict(event='inspection', actual=dict(selected, epoch=1, access={})),
                dict(event='schema_refusal', stage='live-and-resume', status=dict(status='pending'),
                     rejected=11, committed=10)]
        self.assertEqual(check_legacy('fixed', rows), {'cuts': [10]})
        del rows[7]
        with self.assertRaises(AssertionError):
            check_legacy('fixed', rows)

    def test_forged_controls(self):
        fixed = [dict(event='schema_refusal', stage='live-and-resume', rejected=11, committed=10)]
        nullable = [dict(event='inspection', actual=dict(lineage=dict(mapping=2, gap=True)))] * 4
        for case, rows in [('fixed', fixed), ('nullable', nullable)]:
            with self.subTest(case=case), self.assertRaises(AssertionError):
                check_legacy(case, rows)

    def test_private_archive(self):
        with (tempfile.TemporaryDirectory() as parent,
              patch('native_ms148_source_report.DIAGNOSIS_ROOT', Path(parent)),
              tempfile.TemporaryDirectory(prefix='ms148-unselected-', dir=parent) as name):
            root = Path(name)
            seed = dict(source='slot', cut=42)
            obj = dict(size=1, index=0, sha256=hashlib.sha256(b'a').hexdigest())
            data = json.dumps(dict(objects={'k': obj}, status=dict(active=False, confirmed=42),
                                   slot=dict(slot_name='wfslot'), source='slot')).encode()
            row = dict(path=name, cut=42, count=1, sha256=hashlib.sha256(data).hexdigest())
            (root / 'diagnosis.json').write_bytes(data)
            (root / '0').write_bytes(b'a')
            verify_diagnosis(row, seed, {'k': 1})
            with self.assertRaises(AssertionError):
                verify_diagnosis(row, seed, {'stale': 1})
            (root / '0').write_bytes(b'b')
            with self.assertRaises(AssertionError):
                verify_diagnosis(row, seed, {'k': 1})
            (root / 'diagnosis.json').write_bytes(b'{}')
            with self.assertRaises(AssertionError):
                verify_diagnosis(row, seed, {'k': 1})

    def test_markers(self):
        with tempfile.TemporaryDirectory() as root:
            off, on = Path(root) / 'ordinary', Path(root) / 'gated'
            off.write_bytes(b'ordinary')
            on.write_bytes(b'ms148-source-sent ms148-source-cut ms148-source-step ms148-source-handoff ms148-source-crash')
            check(on, off, off)
            for args in ((off, off, off), (on, on, off), (on, off, on)):
                with self.assertRaises(AssertionError):
                    check(*args)


if __name__ == '__main__':
    unittest.main()
