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
    result += [event(name) for name in ('oracle', 'observed', 'feedback') for _ in range(13)]
    result += [event('ms140_wire', sent=1, received=1), event('worker_exit_sample', peak_rss_bytes=1, cpu_seconds=1)]
    result += [event('manual_stop'), event('drain_result'), event('worker_exit_sample', peak_rss_bytes=1, cpu_seconds=1)] if arm == 'recovery' else []
    result += [event('ms140_economics_expiry') for _ in range(3)] if arm == 'expiry' else []
    stats = {'peak_count': 2, 'peak_bytes': 20, 'live_count': 1, 'live_bytes': 10,
             'request_budget': {'total': 20, 'product': 20, 'control': 0, 'cleanup': 0, 'refused': 0}}
    mutations = []
    for window in range(1, 4):
        for i in range(4):
            result.append(event('ms140_economics_transaction', arm=arm, window=window, index=i, mutations=4,
                                schedule_miss_ns=0, offer_to_verified_read_ns=1, commit_to_read_ns=1, cut=window * 10 + i))
            if arm == 'recovery' and window == 3 and i == 1:
                result.append(event('ms140_economics_recovery', elapsed_ns=1, cut=window * 10 + i))
        written = [f'ns/wal/{window * 10 + i:020}.sst' for i in range(4)]
        previous = [f'ns/wal/{window:020}.sst']
        start_inventory = {previous[0]: 1}
        sst = 'old' if window == 1 else 'merged'
        settled = {f'ns/compacted/{sst}.sst': 10}
        if window == 1:
            settled['ns/compacted/old2.sst'] = 10
        mutations.append({'method': 'DELETE', 'keys': previous + written[:2], 'outcome': 'response',
                          'delivery': 'delivered', 'status': 200, 'request_bytes': 0, 'started_ns': window * 100 + 10,
                          'before': {k: 1 for k in previous + written[:2]}, 'after': {k: None for k in previous + written[:2]}})
        mutations.extend({'method': 'PUT', 'keys': [key], 'outcome': 'response',
                          'status': 200, 'request_bytes': 1, 'started_ns': window * 100 + i} for i, key in enumerate(written))
        result += [event('ms140_economics_measure', window=window, phase='window_start', monotonic_ns=window * 100 - 1, process_roles={}),
                   *[event('lifecycle_maintenance', cycle=window, stage='age-collect', attempt=i) for i in range(6)],
                   event('ms140_drain_read', window=window, cut=window * 10 + 3, inventory=settled, frontier=[]),
                   *[event('lifecycle_maintenance', cycle=window, stage='age-collect', attempt=i) for i in range(6, 9)],
                   event('ms140_economics_reclamation', window=window, ns=window * 100 + 90, retired_frontier=[], written_wal=written,
                         reclaimed_wal=written[:2], previous_wal=previous, inventory_start=start_inventory),
                   event('ms140_economics_references', window=window, inventory=settled,
                         protected=list(settled), unreferenced={}, eligible_ssts={}, delete_attempts_still_present=[],
                         l0=[{'sst': {'id': 'old'}}, {'sst': {'id': 'old2'}}] if window == 1 else [],
                         compacted=[] if window == 1 else [{'id': 1, 'sst_views': [{'sst': {'id': 'merged'}}]}],
                         replay_after_wal_id=99, verified_suffix_files=0, highwaters={'wal_id': 100}),
                   event('ms140_economics_window', arm=arm, window=window, offered=4, published=4, elapsed_ns=1, inventory_after=settled),
                   event('ms140_economics_debt', window=window, objects=len(settled), bytes=sum(settled.values()))]
    result += [event('ms140_economics_delivery_state', window=0, index=None,
                     **{k: 0 for k in report.costs.DELIVERY_STATS}) for _ in range(16)]
    result += [event('ms140_economics_measure', process_roles={}, object_counters=copy.deepcopy(stats)) for _ in range(15)]
    count = {'one': 1, 'three': 3, 'slow': 1, 'recovery': 1, 'expiry': 1}.get(arm, 0)
    delivery, replay = {'slow': (3, 9), 'expiry': (0, 0)}.get(arm, (12 * count, 0))
    result += [event('ms140_economics_delivery', commit_to_client_ns=1) for _ in range(delivery)]
    result += [event('ms140_economics_replay', commit_to_client_ns=1) for _ in range(replay)]
    units = 4 if arm == 'expiry' else 13 * count
    result += [event('ms140_unit_bytes', encoded_json_bytes=10, duplicate=False, snapshot=False) for _ in range(units)]
    result += [event('ms140_pull', encoded_json_bytes=1, latency_ns=1) for _ in range(units)]
    result += [event(name) for name in ('ms140_signed_page', 'ms140_applied') for _ in range(units)]
    result += [event('ms140_control', operation='ack', success=True, latency_ns=1) for _ in range(units)]
    result += [event('ms140_economics_reservation', window=3, wal_ids=11, available=21)] if arm == 'recovery' else []
    result += [event('ms140_economics_resnapshot', elapsed_ns=1) for _ in range(3)] if arm == 'expiry' else []
    result += [event('ms140_store_close', truncated=False, mutations=mutations, inventory={'ns/compacted/merged.sst': 10}, stats=copy.deepcopy(stats)),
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

    def test_reclamation_negative_controls(self):
        def first(rows, name):
            return next(r for r in rows if r['event'] == name)
        changes = [
            lambda rows: first(rows, 'ms140_economics_reclamation').update(written_wal=[]),
            lambda rows: first(rows, 'ms140_economics_reclamation').update(reclaimed_wal=[]),
            lambda rows: first(rows, 'ms140_economics_reclamation').update(previous_wal=[]),
            lambda rows: first(rows, 'ms140_economics_references').update(replay_after_wal_id=0),
            lambda rows: first(rows, 'ms140_economics_references').update(verified_suffix_files=65),
            lambda rows: first(rows, 'ms140_economics_references').update(eligible_ssts=None),
            lambda rows: first(rows, 'ms140_economics_references').update(protected=[]),
            lambda rows: first(rows, 'ms140_economics_debt').update(bytes=11),
            lambda rows: first(rows, 'ms140_store_close').update(mutations=[]),
            lambda rows: first(rows, 'ms140_drain_read').update(cut=-1),
            lambda rows: first(rows, 'ms140_economics_reclamation').update(retired_frontier=['private/compacted/missing.sst']),
            lambda rows: first(rows, 'ms140_economics_references').update(unreferenced={'private/metadata': 1}),
        ]
        for change in changes:
            rows = copy.deepcopy(self.rows)
            change(rows)
            self.assertFalse(report.reduce_campaign(rows)['campaign_complete'])

    def test_physical_disappearance_and_compaction(self):
        rows = fixture('absent-0', 'one')
        refs = [r for r in rows if r['event'] == 'ms140_economics_references']
        windows = [r for r in rows if r['event'] == 'ms140_economics_window']
        debts = [r for r in rows if r['event'] == 'ms140_economics_debt']
        reclaimed = next(r for r in rows if r['event'] == 'ms140_economics_reclamation')['reclaimed_wal'][0]
        refs[0]['inventory'][reclaimed] = 1
        refs[0]['protected'].append(reclaimed)
        windows[0]['inventory_after'] = dict(refs[0]['inventory'])
        debts[0].update(objects=3, bytes=21)
        result = report.reduce_case(rows, 'absent-0')
        self.assertIn('WAL write or physical disappearance not established', result['issues'])
        rows = fixture('absent-0', 'one')
        prior = next(r for r in rows if r['event'] == 'ms140_economics_reclamation')['previous_wal'][0]
        ref = next(r for r in rows if r['event'] == 'ms140_economics_references')
        ref['inventory'][prior] = 1
        ref['protected'].append(prior)
        next(r for r in rows if r['event'] == 'ms140_economics_window')['inventory_after'] = dict(ref['inventory'])
        next(r for r in rows if r['event'] == 'ms140_economics_debt').update(objects=3, bytes=21)
        self.assertIn('WAL write or physical disappearance not established', report.reduce_case(rows, 'absent-0')['issues'])
        rows = fixture('absent-0', 'one')
        for ref in [r for r in rows if r['event'] == 'ms140_economics_references']:
            ref['compacted'] = []
        self.assertIn('compaction and physical prior L0 removal not established', report.reduce_case(rows, 'absent-0')['issues'])

    def test_watermark_proof_and_poll_order(self):
        rows = fixture('absent-0', 'one')
        drain = next(r for r in rows if r['event'] == 'ms140_drain_read' and r['window'] == 2)
        key = 'ns/compacted/frontier.sst'
        drain['inventory'] = {**drain['inventory'], key: 10}
        drain['frontier'] = [key]
        claim = next(r for r in rows if r['event'] == 'ms140_economics_reclamation' and r['window'] == 2)
        claim['retired_frontier'] = [key]
        close = next(r for r in rows if r['event'] == 'ms140_store_close')
        close['mutations'].append({'method': 'DELETE', 'keys': [key], 'outcome': 'response',
                                   'delivery': 'delivered', 'status': 200, 'request_bytes': 0,
                                   'started_ns': 220, 'before': {key: 10}, 'after': {key: None}})
        watermark = {'event': 'ms140_watermark_check', 'window': 2, 'marker': 'frontier',
                     'inventory': dict(drain['inventory']),
                     'checks': {k: True for k in ('completed', 'marker_cut', 'job_cut', 'sole_unused', 'stored')}}
        rows.insert(rows.index(drain), watermark)
        self.assertEqual(report.reduce_case(rows, 'absent-0')['status'], 'observed')
        frontier_only = copy.deepcopy(rows)
        next(r for r in frontier_only if r['event'] == 'ms140_economics_references')['l0'] = []
        result = report.reduce_case(frontier_only, 'absent-0')
        self.assertTrue(result['compaction_and_l0_removal_observed'])
        self.assertIn('settled prior L0 disappearance with compaction not established', result['issues'])
        self.assertEqual(result['status'], 'incomplete')
        for mutation in ('delete', 'delete_poll', 'shift', 'completed', 'marker_cut', 'job_cut', 'sole_unused', 'stored'):
            broken = copy.deepcopy(rows)
            proof = next(r for r in broken if r['event'] == 'ms140_watermark_check')
            if mutation == 'delete':
                broken.remove(proof)
            elif mutation == 'delete_poll':
                broken.remove(next(r for r in broken if r.get('cycle') == 2 and r.get('attempt') == 3))
            elif mutation == 'shift':
                poll = next(r for r in broken if r.get('cycle') == 2 and r.get('attempt') == 6)
                broken.remove(poll)
                broken.insert(broken.index(proof), poll)
            else:
                proof['checks'][mutation] = False
            self.assertNotEqual(report.reduce_case(broken, 'absent-0')['status'], 'observed', mutation)

    def test_removed_wal_and_metadata_debt(self):
        rows = fixture('absent-0', 'one')
        close = next(r for r in rows if r['event'] == 'ms140_store_close')
        close['mutations'] = [m for m in close['mutations'] if m['method'] != 'DELETE']
        self.assertIn('WAL write or physical disappearance not established', report.reduce_case(rows, 'absent-0')['issues'])
        rows = fixture('absent-0', 'one')
        ref = [r for r in rows if r['event'] == 'ms140_economics_references'][1]
        ref['inventory']['ns/metadata'] = 1
        ref['unreferenced']['ns/metadata'] = 1
        next(r for r in rows if r['event'] == 'ms140_economics_window' and r['window'] == 2)['inventory_after'] = dict(ref['inventory'])
        next(r for r in rows if r['event'] == 'ms140_economics_debt' and r['window'] == 2).update(objects=len(ref['inventory']), bytes=sum(ref['inventory'].values()))
        self.assertIn('settled deletion debt grew', report.reduce_case(rows, 'absent-0')['issues'])

    def test_recovery_reservation_and_placement(self):
        rows = fixture('recovery-0', 'one')
        self.assertNotIn('recovery window or WAL reservation invalid', report.reduce_case(rows, 'recovery-0')['issues'])
        next(r for r in rows if r['event'] == 'ms140_economics_reservation')['wal_ids'] = 10
        self.assertIn('recovery window or WAL reservation invalid', report.reduce_case(rows, 'recovery-0')['issues'])
        rows = fixture('recovery-0', 'one')
        recovery = next(r for r in rows if r['event'] == 'ms140_economics_recovery')
        rows.remove(recovery)
        rows.insert(3, recovery)
        self.assertIn('recovery window or WAL reservation invalid', report.reduce_case(rows, 'recovery-0')['issues'])

    def test_observed_cost_fields(self):
        rows = fixture('absent-0', 'one')
        rows.insert(4, {'event': 'worker_exit_sample', 'peak_rss_bytes': 100, 'cpu_seconds': 2.5})
        rows.insert(5, {'event': 'ms140_pull', 'slot': 9, 'ns': 100, 'latency_ns': 20, 'encoded_json_bytes': 12})
        rows.insert(6, {'event': 'ms140_unit_bytes', 'slot': 9, 'ns': 150, 'snapshot': True, 'duplicate': False, 'encoded_json_bytes': 10})
        next(r for r in rows if r['event'] == 'ms140_economics_measure' and 'object_counters' in r)['object_counters'].update(peak_count=46, peak_bytes=400)
        result = report.reduce_case(rows, 'absent-0')
        self.assertEqual(result['proxy_peak_objects'], 46)
        self.assertEqual(result['proxy_peak_bytes'], 400)
        self.assertEqual(result['worker_exit_peak_rss_bytes'], 100)
        self.assertEqual(result['worker_exit_cpu_seconds'], 3.5)
        self.assertEqual(result['snapshot_first_pull_to_unit_ns']['values'], [70])
        self.assertEqual(result['observed_inventory_peak_objects'], 2)
        self.assertNotIn('ns/compacted/', json.dumps(result))

    def test_expiry_probes_excluded_from_snapshot_timing(self):
        rows = fixture('expiry-0', 'one')
        pos = 4
        rows[pos:pos] = [
            {'event': 'ms140_pull', 'slot': 0, 'ns': 100, 'latency_ns': 10, 'encoded_json_bytes': 1},
            {'event': 'ms140_unit_bytes', 'slot': 0, 'ns': 120, 'snapshot': True, 'duplicate': False, 'encoded_json_bytes': 1},
            {'event': 'ms140_pull', 'slot': 0, 'ns': 200, 'latency_ns': 10, 'encoded_json_bytes': 1},
            {'event': 'ms140_pull', 'slot': 0, 'ns': 3000, 'latency_ns': 10, 'encoded_json_bytes': 1},
            {'event': 'ms140_unit_bytes', 'slot': 0, 'ns': 3020, 'snapshot': True, 'duplicate': False, 'encoded_json_bytes': 1},
        ]
        self.assertEqual(report.reduce_case(rows, 'expiry-0')['snapshot_first_pull_to_unit_ns']['values'], [30])

    def test_required_evidence_and_proxy_bounds(self):
        for point, event_name in [('one-0', name) for name in ('oracle', 'observed', 'feedback', 'ms140_pull', 'ms140_signed_page', 'ms140_applied', 'ms140_wire', 'worker_exit_sample')] + [('recovery-0', 'manual_stop'), ('recovery-0', 'drain_result'), ('expiry-0', 'ms140_economics_expiry')]:
            rows = fixture(point, 'one')
            rows = [row for row in rows if row['event'] != event_name]
            self.assertNotEqual(report.reduce_case(rows, point)['status'], 'observed', event_name)
        rows = fixture('absent-0', 'one')
        next(r for r in rows if r['event'] == 'ms140_economics_measure' and 'object_counters' in r)['object_counters']['peak_count'] = 9999
        self.assertNotEqual(report.reduce_case(rows, 'absent-0')['status'], 'observed')

    def test_mutation_byte_time_bounds(self):
        def mutation(a, b, before, after):
            return {'started_ns': a, 'ended_ns': b, 'keys': ['private'],
                    'before': {'private': before}, 'after': {'private': after}}
        mutations = [mutation(1, 3, None, 2), mutation(5, 7, 2, 4)]
        self.assertEqual(report.mutation_byte_time(mutations, {'private': 4}),
                         {'duration_ns': 6, 'lower_byte_ns': 8, 'upper_byte_ns': 16})
        mutations[1]['started_ns'] = 2
        self.assertIsNone(report.mutation_byte_time(mutations, {'private': 4}))
        mutations[1]['started_ns'] = 5
        self.assertIsNone(report.mutation_byte_time(mutations, {'private': 3}))

    def test_wire_and_queue_attribution(self):
        rows = fixture('absent-0', 'one')
        rows.append({'event': 'observed', 'stats': {'peak_queued': 2}})
        rows += [{'event': 'lifecycle_maintenance', 'stage': 'age-collect', 'cycle': 1, 'attempt': 0}] * 2
        result = report.reduce_case(rows, 'absent-0')
        self.assertEqual(result['worker_command_wire_bytes'], {'sent': 1, 'received': 1})
        self.assertEqual(result['sampled_cdc_peak_queued'], 2)
        self.assertEqual(result['measured_drain_poll_wait_lower_bound_ns'], 13_500_000_000)

    def test_phase_rates_transfer_and_cpu(self):
        rows = [
            {'event': 'ms140_economics_measure', 'window': 1, 'phase': 'window_start', 'monotonic_ns': 1_000_000_000,
             'process_roles': {'worker': {'pid': 1, 'cpu_time': '00:01.00'}}},
            {'event': 'ms140_economics_transaction', 'ns': 1_200_000_000},
            {'event': 'ms140_economics_replay', 'ns': 1_300_000_000},
            {'event': 'ms140_unit_bytes', 'ns': 1_400_000_000, 'snapshot': False, 'duplicate': False},
            {'event': 'ms140_unit_bytes', 'ns': 1_500_000_000, 'snapshot': False, 'duplicate': True},
            {'event': 'ms140_economics_measure', 'window': 1, 'phase': 'drain_start', 'monotonic_ns': 2_000_000_000,
             'process_roles': {'worker': {'pid': 1, 'cpu_time': '00:01.50'}}},
        ]
        mutations = [{'started_ns': 1_100_000_000, 'ended_ns': 1_200_000_000, 'request_bytes': 10,
                      'outcome': 'response', 'status': 200},
                     {'started_ns': 1_900_000_000, 'ended_ns': 2_100_000_000, 'request_bytes': 4}]
        phase = report.phase_evidence(rows, mutations)[0]
        self.assertEqual(phase['verified_published_per_second'], 1)
        self.assertEqual(phase['delivered_units_per_second'], 1)
        self.assertEqual(phase['nonduplicate_nonsnapshot_units_per_second'], 1)
        self.assertIsNone(phase['admitted_per_second'])
        self.assertEqual(phase['object_mutation_request_transfer']['successful_request_bytes'], 10)
        self.assertEqual(phase['object_mutation_request_transfer']['boundary_overlaps'], 1)
        self.assertEqual(phase['sampled_process_cpu_seconds']['worker'], 0.5)
        rows[-1]['process_roles']['worker']['pid'] = 2
        self.assertIsNone(report.phase_evidence(rows, mutations)[0]['sampled_process_cpu_seconds']['worker'])
        rows[-1]['monotonic_ns'] = rows[0]['monotonic_ns']
        self.assertEqual(report.phase_evidence(rows, mutations), [])

    def test_peak_must_cover_intermediate_stock_even_after_settlement(self):
        for peak in (dict(peak_count=1, peak_bytes=10), dict(peak_count=None), dict(peak_bytes='20')):
            rows = fixture('one-0', 'one-0')
            for row in rows:
                for key in ('stats', 'object_counters'):
                    if key in row and 'peak_count' in row[key]:
                        row[key].update(peak)
            self.assertEqual(report.reduce_case(rows, 'one-0')['status'], 'incomplete')

    def test_proxy_peaks_and_budget_reconcile(self):
        for field, value in [('peak_count', 0), ('peak_bytes', 1)]:
            rows = fixture('one-0', 'one-0')
            next(r for r in rows if r['event'] == 'ms140_store_close')['stats'][field] = value
            self.assertNotEqual(report.reduce_case(rows, 'one-0')['status'], 'observed')
        for budget in (dict(total=0, product=1, control=0, cleanup=0, refused=0),
                       dict(total=1, product=0, control=1, cleanup=2, refused=0),
                       dict(total=89, product=0, control=89, cleanup=0, refused=0)):
            rows = fixture('one-0', 'one-0')
            next(r for r in rows if r['event'] == 'ms140_store_close')['stats']['request_budget'] = budget
            self.assertIn('request budget mismatch', report.reduce_case(rows, 'one-0')['issues'])

        rows = fixture('one-0', 'one-0')
        next(r for r in rows if r['event'] == 'ms140_store_close')['stats']['request_budget'].update(total=0, product=0)
        self.assertIn('request budget below mutation attempts', report.reduce_case(rows, 'one-0')['issues'])

    def test_cpu_and_mutations(self):
        rows = fixture('absent-0', 'one')
        sample = next(r for r in rows if r['event'] == 'ms140_economics_measure')
        sample['process_roles'] = {'worker': {'pid': 11, 'cpu_time': '01:02.50', 'rss_kib': 8},
                                   'postgres_postmaster': {'pid': 12, 'cpu_time': '00:01.00'},
                                   'silo_cgroup': 'usage_usec 2500000\n12345\n'}
        result = report.reduce_case(rows, 'absent-0')
        self.assertEqual(result['sampled_process_cpu_seconds']['worker'], 62.5)
        self.assertEqual(result['silo_sampled_cgroup_cpu_seconds'], 2.5)
        self.assertEqual(result['silo_cgroup_peak_memory_bytes'], 12345)
        self.assertEqual(result['object_mutation_attempts']['PUT']['success'], 12)
        self.assertEqual(result['object_mutation_attempted_bytes']['PUT'], 12)
        self.assertTrue(result['compaction_and_l0_removal_observed'])
        self.assertNotIn('ns/wal/', json.dumps(result))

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
