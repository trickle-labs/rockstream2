"""Offline negative controls for application evidence reduction."""
import copy
import unittest
import application_report as report

PINS = ('a' * 40, 'b' * 64, 'c' * 64, 'd' * 64)


def fixture():
    stats = {'live_count': 1, 'live_bytes': 3, 'peak_count': 1, 'peak_bytes': 3,
             'operations_inflight': 0, 'wire_handler_iterations': 0, 'failed_deletes': 0, 'containment_stops': 0, 'transport_failure_total': 0, 'request_budget': {'total': 1, 'product': 1, 'control': 0, 'cleanup': 0, 'refused': 0}}
    mutation = {'method': 'PUT', 'keys': ['private'], 'before': {'private': None},
                'after': {'private': 3}, 'started_ns': 1, 'ended_ns': 2,
                'outcome': 'response', 'delivery': 'delivered', 'status': 200}
    def event(name, **fields):
        return {'event': name, **fields}
    return [event('fixture_start', case='ms140', count=5, fixture_id='private-id', revision=PINS[0], binary_sha256=PINS[2], image=report.IMAGE),
            event('ms140_store_open', inventory={}),
            event('fixture_pin', source_revision=PINS[0], source_tree_sha256=PINS[1], binary_sha256=PINS[2], postgresql_settings_sha256=PINS[3], postgresql_version='180007', silo_image=report.IMAGE, max_requests=8192, max_seconds=180, object_ceiling=768, byte_ceiling=48 << 20, starting_inventory={}, silo={'fixture_id': 'private-id'}),
            event('ms140_case', case='sales', campaign='application'),
            *[event(e) for e in ('ms140_cold', 'ms140_partial', 'ms140_expired', 'ms140_obsolete')],
            event('ms140_store_close', inventory={'private': 3}, stats=stats, mutations=[mutation], truncated=False),
            event('silo_teardown', removed=True), event('silo_stop', returncode=0), event('silo_network_teardown', removed=True),
            event('cleanup_verified', fixture_id='private-id'), event('ms140_case_complete', case='sales', campaign='application')]


class Controls(unittest.TestCase):
    def check_case(self, rows):
        return report.reduce_case(rows, 'application', 'sales', PINS)

    def test_complete_and_secret_free(self):
        result = self.check_case(fixture())
        self.assertEqual(result['status'], 'observed')
        self.assertNotIn('private', str(result))
        self.assertFalse(report.reduce_campaign(fixture(), 'application', PINS)['campaign_complete'])

    def test_missing_cleanup_pin_and_observation(self):
        for event in ('cleanup_verified', 'fixture_pin', 'ms140_cold'):
            rows = [r for r in fixture() if r['event'] != event]
            self.assertEqual(self.check_case(rows)['status'], 'incomplete')

    def test_paired_histories_need_equal_then_distinct_results(self):
        def history(name, terminal):
            data = fixture()
            for r in data:
                if r['event'] == 'fixture_pin':
                    r.update(case='ms140', bucket=name)
                if r['event'] in ('ms140_case', 'ms140_case_complete'):
                    r.update(campaign='paired', case=f'1-{name}')
            for label, i, row in [('equal', 1, 10), ('distinguished', 2, terminal)]:
                data.insert(-1, dict(event=f'ms130_{label}_endpoint', query=1,
                                     history=name, cut=i, sequence=i, rows=[[[row], 1]]))
            return data
        left, right = history('present', 1), history('absent', 2)
        self.assertEqual(report.compare(left, right, ms140_query=1), 'ms140')
        for wrong in (history('absent', 1), history('present', 2)):
            with self.assertRaises(ValueError):
                report.compare(left, wrong, ms140_query=1)
        with self.assertRaises(ValueError):
            report.compare(left, right, ms140_query=2)

    def test_inventory_and_conflict(self):
        rows = fixture()
        close = next(r for r in rows if r['event'] == 'ms140_store_close')
        close['mutations'][0].update(status=412)
        self.assertIn('failed mutation changed inventory', self.check_case(rows)['issues'])
        close['inventory'] = {}
        self.assertIn('close inventory mismatch', self.check_case(rows)['issues'])

    def test_pending_prefix_is_not_double_counted(self):
        rows = fixture()
        mutation = copy.deepcopy(next(r for r in rows if r['event'] == 'ms140_store_close')['mutations'][0])
        rows.insert(-1, {'event': 'ms140_pending_mutations', 'truncated': False, 'mutations': [mutation]})
        result = self.check_case(rows)
        self.assertEqual(result['object_mutations']['success'], 1)
        self.assertEqual(result['status'], 'incomplete')
        rows[-2]['mutations'] = []
        self.assertIn('pending mutation trace mismatch', self.check_case(rows)['issues'])

    def test_duplicate_case_and_wrong_order(self):
        rows = fixture()
        result = report.reduce_campaign(rows + copy.deepcopy(rows), 'application', PINS)
        self.assertFalse(result['campaign_complete'])
        self.assertIn('fixture identity reused or missing', result['cases'][1]['issues'])
        self.assertIn('case identity missing or mismatched', result['cases'][1]['issues'])


if __name__ == '__main__':
    unittest.main()
