"""Negative controls for the sanitized MS-140 evidence verifier."""
import copy
import importlib.util
import json
from pathlib import Path
import unittest

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('evidence_check', HERE / 'check.py')
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


class EvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = [json.loads(line) for line in (HERE / 'sales-1.jsonl').read_text().splitlines()]

    def altered(self):
        return copy.deepcopy(self.rows)

    def test_observation(self):
        self.assertEqual(check.verify(self.rows)['settled_objects'], 15)
        self.assertEqual(check.verify(self.rows)['post_build_objects'], 20)

    def test_skip_c_and_missing_retraction(self):
        rows = self.altered()
        rows[:] = [r for r in rows if not (r['event'] == 'ms140_applied' and r['slot'] == 0 and r['boundary'][0] == 4)]
        with self.assertRaises(check.EvidenceError): check.verify(rows)
        rows = self.altered()
        page = next(r for r in rows if r['event'] == 'ms140_signed_page' and r['slot'] == 1 and r['boundary'][0] == 2)
        page['rows'] = [r for r in page['rows'] if r[3] > 0]
        with self.assertRaises(check.EvidenceError): check.verify(rows)

    def test_wrong_snapshot_and_partial_ack(self):
        rows = self.altered()
        next(r for r in rows if r['event'] == 'oracle')['boundary'][1] += 1
        with self.assertRaises(check.EvidenceError): check.verify(rows)
        rows = self.altered()
        next(r for r in rows if r['event'] == 'ms140_partial')['partial_ack_rejected'] = False
        with self.assertRaises(check.EvidenceError): check.verify(rows)

    def test_missing_signed_page_or_cursor_replay(self):
        rows = self.altered()
        rows.remove(next(r for r in rows if r['event'] == 'ms140_signed_page' and r['boundary'][0] == 3 and r['slot'] == 0))
        with self.assertRaises(check.EvidenceError): check.verify(rows)
        rows = self.altered()
        next(r for r in rows if r['event'] == 'ms140_applied' and r['duplicate'])['duplicate'] = False
        with self.assertRaises(check.EvidenceError): check.verify(rows)

    def test_missing_obsolete_proof_and_truncated_inventory(self):
        rows = self.altered()
        next(r for r in rows if r['event'] == 'ms140_obsolete')['remaining'] = 1
        with self.assertRaises(check.EvidenceError): check.verify(rows)
        rows = self.altered()
        next(r for r in rows if r['event'] == 'ms140_store_close')['truncated'] = True
        with self.assertRaises(check.EvidenceError): check.verify(rows)

    def test_settlement_and_post_build_are_distinct(self):
        rows = self.altered()
        next(r for r in rows if r['event'] == 'lifecycle_settled_debt')['objects'] = 20
        with self.assertRaises(check.EvidenceError): check.verify(rows)
        rows = self.altered()
        next(r for r in rows if r['event'] == 'ms140_obsolete')['inventory'].popitem()
        with self.assertRaises(check.EvidenceError): check.verify(rows)

    def test_pin_or_failure_cannot_be_hidden(self):
        rows = self.altered()
        next(r for r in rows if r['event'] == 'fixture_pin')['binary_sha256'] = '0' * 64
        with self.assertRaises(check.EvidenceError): check.verify(rows)
        rows = self.altered(); rows.append({'event': 'failure'})
        with self.assertRaises(check.EvidenceError): check.verify(rows)

    def test_age_timeout_and_lost_protection(self):
        for event, field, value in [('ms140_expired', 'elapsed_ms', 60_000),
                                    ('ms140_compaction', 'required', [])]:
            with self.subTest(event=event):
                rows = self.altered()
                next(r for r in rows if r['event'] == event)[field] = value
                with self.assertRaises(check.EvidenceError): check.verify(rows)

    def test_no_raw_locations_or_credentials(self):
        text = (HERE / 'sales-1.jsonl').read_text().lower()
        for value in ('/private/', '/users/', '127.0.0.1', 'localhost', 'password', 'credential', 'docker_host', 'ms140-v1/'):
            self.assertNotIn(value, text)


if __name__ == '__main__':
    unittest.main()
