"""Synthetic controls for the private economics report; no campaign data needed."""
import copy
import importlib.util
import json
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('cost_report', Path(__file__).with_name('cost_report.py'))
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)


def fixture(point, identity):
    arm = point.rsplit('-', 1)[0]
    def event(name, **kw):
        return {'event': name, **kw}
    result = [event('fixture_start', fixture_id=identity),
              event('fixture_pin', silo={'fixture_id': identity}, postgresql_version='180007',
                    max_requests=8192, object_ceiling=768, byte_ceiling=48 << 20, starting_inventory={},
                    source_revision='revision', source_tree_sha256='tree', binary_sha256='binary',
                    postgresql_settings_sha256='settings', silo_image='image'),
              event('ms140_case', case=point, campaign='economics'),
              event('ms140_economics_start', arm=arm)]
    for window in range(1, 4):
        for i in range(4):
            result.append(event('ms140_economics_transaction', arm=arm, window=window, index=i, mutations=4,
                                schedule_miss_ns=0, offer_to_verified_read_ns=1, commit_to_read_ns=1))
        result += [event('ms140_economics_window', arm=arm, window=window, offered=4, published=4, elapsed_ns=1),
                   event('ms140_economics_debt', window=window, objects=15, bytes=100)]
    result += [event('ms140_economics_delivery_state', window=0, index=None,
                     **{k: 0 for k in report.costs.DELIVERY_STATS}) for _ in range(16)]
    result += [event('ms140_economics_measure', process_roles={}) for _ in range(15)]
    count = {'one': 1, 'three': 3, 'slow': 1, 'recovery': 1, 'expiry': 1}.get(arm, 0)
    delivery, replay = {'slow': (3, 9), 'expiry': (0, 0)}.get(arm, (12 * count, 0))
    result += [event('ms140_economics_delivery', commit_to_client_ns=1) for _ in range(delivery)]
    result += [event('ms140_economics_replay', commit_to_client_ns=1) for _ in range(replay)]
    units = 4 if arm == 'expiry' else 13 * count
    result += [event('ms140_unit_bytes', encoded_json_bytes=10, duplicate=False, snapshot=False) for _ in range(units)]
    result += [event('ms140_control', operation='ack', success=True, latency_ns=1) for _ in range(units)]
    result += [event('ms140_economics_recovery', elapsed_ns=1)] if arm == 'recovery' else []
    result += [event('ms140_economics_resnapshot', elapsed_ns=1) for _ in range(3)] if arm == 'expiry' else []
    result += [event('ms140_store_close', truncated=False),
               event('ms140_economics_complete', arm=arm, transactions=12, logical_mutations=48, elapsed_ns=1),
               event('silo_teardown', removed=True), event('silo_stop', returncode=0),
               event('silo_network_teardown', removed=True), event('cleanup_verified', fixture_id=identity),
               event('ms140_case_complete', case=point, campaign='economics')]
    return result


class Tests(unittest.TestCase):
    def setUp(self):
        self.rows = [row for i, point in enumerate(report.EXPECTED) for row in fixture(point, str(i))]

    def test_complete_and_private(self):
        self.rows[0]['secret'] = 'sensitive-private-value'
        result = report.reduce_campaign(self.rows)
        self.assertTrue(result['campaign_complete'])
        self.assertNotIn('sensitive-private-value', json.dumps(result))
        self.assertEqual(result['repetitions'][0]['logical_mutations_reported'], 48)
        self.assertIn('storage byte-time', result['repetitions'][0]['missing_measurements'])

    def test_missing_case_and_missing_transaction(self):
        rows = copy.deepcopy(self.rows)
        rows.remove(next(r for r in rows if r['event'] == 'ms140_economics_transaction'))
        self.assertFalse(report.reduce_campaign(rows)['campaign_complete'])
        self.assertEqual(len(report.reduce_campaign([])['missing_points']), 24)

    def test_failure_cleanup_and_truncated_trace(self):
        for name, field, value in [('cleanup_verified', 'fixture_id', 'wrong'),
                                   ('silo_network_teardown', 'removed', False),
                                   ('ms140_store_close', 'truncated', True),
                                   ('ms140_economics_debt', 'objects', 18)]:
            rows = copy.deepcopy(self.rows)
            next(r for r in rows if r['event'] == name)[field] = value
            self.assertFalse(report.reduce_campaign(rows)['campaign_complete'], name)
        rows = copy.deepcopy(self.rows)
        rows.insert(3, {'event': 'failure', 'message': 'private'})
        self.assertFalse(report.reduce_campaign(rows)['campaign_complete'])

    def test_fixture_reuse_and_pin_change(self):
        rows = copy.deepcopy(self.rows)
        pins = [r for r in rows if r['event'] == 'fixture_pin']
        pins[1]['binary_sha256'] = 'different'
        self.assertFalse(report.reduce_campaign(rows)['campaign_complete'])
        rows = copy.deepcopy(self.rows)
        starts = [r for r in rows if r['event'] == 'fixture_start']
        starts[1]['fixture_id'] = starts[0]['fixture_id']
        self.assertFalse(report.reduce_campaign(rows)['campaign_complete'])

    def test_missing_or_invalid_telemetry(self):
        rows = copy.deepcopy(self.rows)
        rows.remove(next(r for r in rows if r['event'] == 'ms140_economics_delivery_state'))
        self.assertFalse(report.reduce_campaign(rows)['campaign_complete'])
        rows = copy.deepcopy(self.rows)
        next(r for r in rows if r['event'] == 'ms140_economics_transaction')['commit_to_read_ns'] = None
        self.assertIsNone(report.reduce_campaign(rows)['repetitions'][0]['timings_ns']['ms140_economics_transaction.commit_to_read_ns'])


if __name__ == '__main__':
    unittest.main()
