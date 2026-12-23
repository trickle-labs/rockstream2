import copy
import gzip
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location('summary', Path(__file__).with_name('summary.py'))
summary = importlib.util.module_from_spec(spec)
spec.loader.exec_module(summary)


def sample(history):
    present = history == 'present'
    fixture = history
    query = 1
    e = lambda name, **values: dict(event=name, **values)
    pin = dict(case='ms130-1', source_revision='a'*40, source_tree_sha256='b'*64,
               binary_sha256='c'*64, postgresql_settings_sha256='d'*64, postgresql_version='180007',
               silo_image='image', starting_inventory={}, bucket=history, silo={'fixture_id': fixture})
    equal = [[[1, 'x', 100], 1]]
    after = [[[1, 'x', 200 if present else 100], 1]]
    access = dict(affected_keys=1, copied_images=2, probes=3, visits=4)
    recovery = dict(read_copied_rows=1, read_state_rows=1, recovery_result_rows=1, recovery_source_rows=1)
    images = [{'C': [1, 'x']}, {'O': [101, 1, 100]}] + ([{'O': [107, 9, 2000]}] if present else [])
    healthy = {name: dict(cut=13, status='active', rows=[]) for name in ('sales','r2','r4','r5')}
    frozen = {name: dict(cut=12, status='quarantined', failed=13, rows=[]) for name in ('orders','r3')}
    outcomes = dict(healthy, **frozen)
    later = {name: dict(value, cut=14) for name, value in healthy.items()}
    later.update(frozen)
    controls = [('build 1 0 10','pending'),('verify 1','verified'),('activate 1 11','active'),
                ('build 2 1 11','pending'),('verify 2','verified'),('activate 2 11','rejected'),
                ('activate 2 12','rejected'),('verify 2','verified'),('activate 2 12','active'),('build 3 2 14','pending'),('cancel 3','cancelled'),('drop 4 2 14','dropped')]
    rows = [dict(supervisor='setup', elapsed=0, deadline=100),
            e('fixture_start', case='ms130-1', count=5, fixture_id=fixture, revision='a'*40, binary_sha256='c'*64),
            e('fixture_pin', **pin), e('scenario_start', site='w5', query=query, history=history),
            e('ms130_equal_endpoint', query=query, history=history, cut=11, sequence=1, rows=equal),
            e('ms130_view', query=query, cut=11, sequence=1, latency_ns=1, access=access, value={'rows': equal}),
            e('ms130_cold', query=query, ns=20, latency_ns=5,
              inspection=dict(cut=11, sequence=1, lineage={'images': images}, access=recovery),
              view=dict(cut=11, rows=equal)),
            e('ms130_advance', query=query, ns=30, cut=12, sequence=2, latency_ns=5, mutations=1),
            e('observed', cut=12, stats=dict(sequence=2, access={}), results={}),
            e('ms130_distinguished_endpoint', query=query, history=history, cut=12, sequence=2, rows=after),
            e('ms130_continuation', query=query, cut=12, distinguished=True),
            e('ms130_view', query=query, cut=12, sequence=2, latency_ns=1, access=access, value={'rows': after})]
    rows[8]['results'] = {name: dict(cut=12, status='active', rows=[]) for name in ('sales','orders','r2','r3','r4','r5')}
    rows += [e('observed', cut=13, stats=dict(sequence=3, access={}), results=outcomes),
             e('observed', cut=14, stats=dict(sequence=4, access={}), results=later)]
    rows += [e('ms130_control', query=query, command=command, status=status, latency_ns=1, result={'access': access, 'copied': 1, 'applied': 0, 'retained': 0, 'activation_work': 1})
             for command, status in controls]
    rows += [e('lifecycle_maintenance', stage='flush-collect', ns=40, latency_ns=2),
             e('lifecycle_maintenance', stage='age-collect', ns=42, latency_ns=1),
             e('lifecycle_settled_debt', cycle=1, ns=43, objects=3, bytes=100, ceiling_objects=18,
               ceiling_bytes=1000, reclaimed_previous_wal=['wal']),
             e('child_high_water', cumulative_peak_rss_bytes=42, cumulative_child_cpu_seconds=1.5)]
    rows += [e('drain', failures={}, transport_failure_events=[], wire={'PUT': {'incomplete': 0}}) for _ in range(4)]
    rows += [e('silo_teardown', removed=True), e('silo_stop', returncode=0), e('silo_network_teardown', removed=True),
             e('cleanup_verified', fixture_id=fixture), dict(supervisor='cleanup', elapsed=3, code=0, ok=True, drains=4)]
    inventory = dict(peak_count=5, peak_bytes=1000, live_count=3, live_bytes=100,
                     failed_deletes=0, failed_reads=0, transport_failure_total=0, containment_stops=0,
                     operations_inflight=0, wire_handler_iterations=0,
                     wire_operations={'PUT': dict(requests=1, request_bytes=2, response_bytes=3, incomplete=0)},
                     request_budget=dict(total=1, product=1, control=0, cleanup=0))
    return rows, inventory


def write(path, rows, inventory):
    lines = ['scenario ms130-1\n', 'exit init manual peak_rss_bytes 100 cpu_s 0.1 elapsed_s 1.0\n',
             'exit resume manual peak_rss_bytes 200 cpu_s 0.2 elapsed_s 2.0\n',
             'inventory ms130-1 ' + repr(inventory) + '\n']
    lines += [json.dumps(row) + '\n' for row in rows]
    data = ''.join(lines)
    if path.suffix == '.gz':
        with gzip.open(path, 'wt', encoding='utf-8') as output: output.write(data)
    else: path.write_text(data)


class SummaryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.present = Path(self.temp.name) / 'present.jsonl'
        self.absent = Path(self.temp.name) / 'absent.jsonl.gz'
        self.p, self.pi = sample('present')
        self.a, self.ai = sample('absent')
        write(self.present, self.p, self.pi)
        write(self.absent, self.a, self.ai)

    def summarize(self): return summary.summarize([self.present, self.absent])

    def test_reject_overlong_gzip_line_before_decoding_and_excess_inputs_before_open(self):
        with gzip.open(self.absent, 'wb') as stream:
            stream.write(b'x' * (1 << 20) + b'\xff')
        with self.assertRaisesRegex(summary.EvidenceError, 'log exceeds bound'):
            summary.load(self.absent)
        with self.assertRaisesRegex(summary.EvidenceError, 'too many'):
            summary.summarize([Path(self.temp.name) / 'missing.jsonl'] * 15)

    def test_complete_pair_and_gzip(self):
        pair = self.summarize()['pairs'][0]
        self.assertEqual(pair['query'], 1)
        self.assertEqual(pair['present']['cold']['source_images']['hidden_orders'], 1)
        self.assertEqual(pair['absent']['cold']['source_images']['hidden_orders'], 0)
        self.assertEqual(pair['present']['physical']['wire']['PUT']['request_bytes'], 2)
        self.assertEqual(pair['present']['retirement']['reclaimed_wal_objects'], 1)

    def test_missing_cleanup_or_failed_supervision_rejected(self):
        for kind in ('cleanup_verified', 'silo_stop'):
            rows = [row for row in self.p if row.get('event') != kind]
            write(self.present, rows, self.pi)
            with self.subTest(kind=kind), self.assertRaises(summary.EvidenceError): self.summarize()
        rows = copy.deepcopy(self.p); rows[-1]['ok'] = False
        write(self.present, rows, self.pi)
        with self.assertRaises(summary.EvidenceError): self.summarize()

    def test_missing_measurements_rejected(self):
        for kind in ('child_high_water', 'ms130_cold', 'lifecycle_settled_debt', 'ms130_continuation', 'drain'):
            rows = [row for row in self.p if row.get('event') != kind]
            write(self.present, rows, self.pi)
            with self.subTest(kind=kind), self.assertRaises(summary.EvidenceError): self.summarize()
        rows = copy.deepcopy(self.p)
        for row in rows:
            if row.get('event') == 'ms130_view': row['access'] = None
        write(self.present, rows, self.pi)
        with self.assertRaises(summary.EvidenceError): self.summarize()

    def test_incomplete_pair_wrong_pins_or_indistinguishable_history_rejected(self):
        with self.assertRaises(summary.EvidenceError): summary.summarize([self.present])
        rows = copy.deepcopy(self.a)
        next(row for row in rows if row.get('event') == 'fixture_pin')['source_tree_sha256'] = 'e'*64
        write(self.absent, rows, self.ai)
        with self.assertRaises(summary.EvidenceError): self.summarize()
        rows = copy.deepcopy(self.a)
        for row in rows:
            if row.get('event') == 'ms130_distinguished_endpoint': row['rows'] = [[[1, 'x', 200], 1]]
            if row.get('event') == 'ms130_view' and row.get('cut') == 12: row['value']['rows'] = [[[1, 'x', 200], 1]]
        write(self.absent, rows, self.ai)
        with self.assertRaises(summary.EvidenceError): self.summarize()

    def test_frozen_sibling_or_wire_failure_rejected(self):
        rows = copy.deepcopy(self.p)
        result = next(row for row in rows if row.get('event') == 'observed' and row.get('cut') == 14)['results']
        result['r3'] = dict(result['r3'], rows=[['changed']])
        write(self.present, rows, self.pi)
        with self.assertRaises(summary.EvidenceError): self.summarize()
        bad = copy.deepcopy(self.pi); bad['wire_operations']['PUT']['incomplete'] = 1
        write(self.present, self.p, bad)
        with self.assertRaises(summary.EvidenceError): self.summarize()


if __name__ == '__main__': unittest.main()
