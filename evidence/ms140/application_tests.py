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
            *[event(e) for e in ('ms140_cold', 'ms140_partial', 'ms140_expired', 'ms140_obsolete', 'ms140_signed_page', 'ms140_applied')],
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
        self.assertEqual(result['observed_highs'], dict(peak_count=1, peak_bytes=3, requests=1))
        self.assertFalse(report.reduce_campaign(fixture(), 'application', PINS)['campaign_complete'])


    def test_sql_requires_pinned_snapshot_and_client_continuation(self):
        rows = fixture()
        for r in rows:
            if r['event'] in ('ms140_case', 'ms140_case_complete'):
                r.update(campaign='sql', case='cdc-1')
        events = [dict(event='ms140_inspection_time', elapsed_ns=20_000_000_000),
                  dict(event='ms140_sql_view', query=1, direct=False)]
        for i in (1, 2):
            events.extend(dict(event='ms140_client_frame', kind=k) for k in ('begin', 'rows', 'end'))
            events.extend([dict(event='ms140_client_bags', slot=0, boundary=[i,i,1], bags={}),
                           dict(event='ms140_combined_applied', slot=0, boundary=[i,i,1], snapshot=i == 1)])
        events.append(dict(event='ms140_sql_continued', pinned=1, boundary=[2,2,1]))
        rows[4:4] = events
        def status():
            return report.reduce_case(rows, 'sql', 'cdc-1', PINS)['status']
        self.assertEqual(status(), 'observed')
        events[0]['elapsed_ns'] += 1
        self.assertEqual(status(), 'incomplete')
        events[0]['elapsed_ns'] -= 1
        events[-1]['pinned'] = 2
        self.assertEqual(status(), 'incomplete')
        events[-1]['pinned'] = 1
        rows.remove(events[-2])
        self.assertEqual(status(), 'incomplete')

    def test_over_limit_cdc_requires_exact_guard_feedback_and_cold_parent(self):
        rows = fixture()
        for r in rows:
            if r['event'] in ('ms140_case', 'ms140_case_complete'):
                r.update(campaign='limits', case='mutations')
            if r['event'] == 'ms140_applied':
                r.update(boundary=[1, 3, 0])
        refusal = dict(event='ms140_limits_rejected', parent=[1, 3, 0], case='mutations',
                       changes=33, attempted=9, confirmed=3, bytes=1444, guard='transaction mutation limit')
        inspection = dict(event='ms140_limits_inspection', sequence=1, cut=3, elapsed_ns=1)
        inspection['protection'] = dict(pin_cut=3, cuts=[3], acknowledged=[3, None, None])
        drain = dict(event='drain_result', files=0, continuation='Low', ready_tail=709)
        rows[-6:-6] = [refusal, drain, inspection]
        def status():
            return report.reduce_case(rows, 'limits', 'mutations', PINS)['status']
        self.assertEqual(status(), 'observed')
        for record, field, bad in ((refusal, 'changes', 32), (refusal, 'guard', 'postgres frame length'),
                                   (refusal, 'confirmed', 9), (inspection, 'cut', 9),
                                   (inspection, 'protection', {}), (drain, 'ready_tail', 896)):
            old = record[field]
            record[field] = bad
            self.assertEqual(status(), 'incomplete')
            record[field] = old

    def test_synthetic_transcript_excludes_tokens_and_rejects_unknown_text(self):
        rows = fixture()
        frame = dict(event='ms140_client_frame', kind='rows', member='view', slot=0,
                     sequence=2, cut=20, xid=3, ordinal=1, token='private', binding='private',
                     rows=[['North', '2.0000000000000000', -1]])
        rows.insert(-1, frame)
        observed = self.check_case(rows)
        self.assertEqual(observed['status'], 'observed')
        self.assertEqual(observed['observations'][-1]['rows'], frame['rows'])
        self.assertNotIn('private', str(observed))
        for key, value in [('rows', [['private']]), ('member', 'private')]:
            bad = self.check_case(rows[:-2] + [dict(frame, **{key: value})] + rows[-1:])
            self.assertEqual(bad['status'], 'incomplete')
            self.assertNotIn('private', str(bad))

    def test_client_evidence_is_required(self):
        for event in ('ms140_signed_page', 'ms140_applied'):
            rows = [r for r in fixture() if r['event'] != event]
            self.assertEqual(self.check_case(rows)['status'], 'incomplete')


    def test_predecessor_identity_and_settlement(self):
        rows = fixture()
        rows[0].update(case='lifecycle', count=0)
        for r in rows:
            if r['event'] in ('ms140_case', 'ms140_case_complete'):
                r.update(campaign='predecessors', case='w5-0')
        events = [dict(event=e, status='active') for e in ('inspection', 'cold', 'cold_next', 'manual_stop', 'drain_result')]
        events[-1].update(files=0, continuation='Low', ready_tail=709)
        events += [dict(event='advanced', mutations=size, cut=i+1)
                   for i, size in enumerate([4, 4, 4, 1, 1, 1])]
        events += [dict(event='control', command=f'activate {op} 1', status='rejected') for op in (2, 2, 3)]
        events += [dict(event='lifecycle_settled_debt', cycle=i, objects=17, bytes=100,
                        reclaimed_previous_wal=['old']) for i in (1, 2)]
        rows[-1:-1] = events
        check = lambda: report.reduce_case(rows, 'predecessors', 'w5-0', PINS)['status']
        self.assertEqual(check(), 'observed')
        rows[0]['count'] = 5
        self.assertEqual(check(), 'incomplete')
        rows[0]['count'] = 0
        events[-1]['objects'] = 18
        self.assertEqual(check(), 'incomplete')

    def test_fault_recovery_requires_ordered_evidence(self):
        rows = fixture()
        for r in rows:
            if r['event'] in ('ms140_case', 'ms140_case_complete'):
                r.update(campaign='faults', case='register-lost')
        close = next(r for r in rows if r['event'] == 'ms140_store_close')
        close['mutations'][0].update(marker=True, outcome='ambiguous', delivery='failed')
        hit = dict(event='ms140_fault_hit', operation='register', slot=0, request=1,
                   key='private', in_flight=1, withheld_reply=True)
        resolved = dict(event='ms140_fault_resolved', operation='register', slot=0, request=1,
                        key='private', marker=True, selected=True, action='lose',
                        outcome='ambiguous', upstream_status=200)
        events = [dict(event='ms140_fault_negative', state_unchanged=True), hit,
                  dict(event='ms140_fault_remote_held', operation='register', upstream=200),
                  dict(event='ms140_held_stop', handlers=1, operations=1, before=10, requests=10),
                  dict(event='ms140_exit', code=-9), dict(event='drain', failures={}, transport_failure_events=[], failed_deletes=0),
                  resolved, dict(event='ms140_fault_cold_worker', source_disabled=True, local_state_shared=False, elapsed_ns=1),
                  dict(event='drain_result', files=0, continuation='Low', ready_tail=709),
                  dict(event='ms140_fault_offline_drain', continuation='Low', before_tail=896, after_tail=709, drain_calls=1),
                  dict(event='ms140_fault_resume'), dict(event='ms140_fault_oracle'), dict(event='ms140_fault_view'),
                  dict(event='ms140_fault_applied'), dict(event='ms140_fault_retry', selected_before_retry=True)]
        rows[-1:-1] = events
        check = lambda r: report.reduce_case(r, 'faults', 'register-lost', PINS)['status']
        self.assertEqual(check(rows), 'observed')
        for outcome, status in (('not_sent', None), ('ambiguous', 200)):
            broken = copy.deepcopy(rows)
            changes = next(r for r in broken if r['event'] == 'ms140_store_close')['mutations']
            changes.append(dict(changes[0], before={'private': 3}, marker=False,
                                outcome=outcome, delivery='unobserved', status=status))
            with self.subTest(outcome=outcome):
                self.assertEqual(check(broken), 'incomplete')
        for event in ('ms140_held_stop', 'ms140_fault_remote_held', 'ms140_fault_negative', 'ms140_fault_cold_worker', 'drain_result',
                      'ms140_fault_offline_drain', 'ms140_fault_resume', 'ms140_fault_applied'):
            with self.subTest(event=event):
                self.assertEqual(check([r for r in rows if r['event'] != event]), 'incomplete')
        broken = copy.deepcopy(rows)
        next(r for r in broken if r['event'] == 'ms140_fault_offline_drain')['after_tail'] = 896
        self.assertEqual(check(broken), 'incomplete')
        broken = copy.deepcopy(rows)
        next(r for r in broken if r['event'] == 'ms140_store_close')['mutations'][0]['marker'] = False
        self.assertEqual(check(broken), 'incomplete')

    def test_transition_evidence_cannot_be_stripped(self):
        rows = fixture()
        for r in rows:
            if r['event'] in ('ms140_case', 'ms140_case_complete'):
                r.update(campaign='transitions', case='replacement-drop')
        transcript = []
        for i in range(3):
            for kind in ('begin', 'rows', 'end'):
                transcript.append(dict(event='ms140_client_frame', kind=kind))
            transcript.extend([dict(event='ms140_client_bags', slot=0, boundary=[i], bags={}),
                               dict(event='ms140_combined_applied', slot=0, boundary=[i])])
        transcript.extend([dict(event='ms140_transition_drop'),
                           dict(event='ms140_transition_inspection', phase='dropped', operation=3),
                           dict(event='ms140_retirement_control', before=1, after=0),
                           dict(event='ms140_transition_recreated', stale_cursor_rejected=True, pin_released=True),
                           dict(event='ms140_transition_pin_observation')])
        rows[-1:-1] = transcript
        check = lambda r: report.reduce_case(r, 'transitions', 'replacement-drop', PINS)['status']
        self.assertEqual(check(rows), 'observed')
        for event in ('ms140_client_frame', 'ms140_client_bags', 'ms140_combined_applied',
                      'ms140_transition_inspection', 'ms140_retirement_control'):
            with self.subTest(event=event):
                self.assertEqual(check([r for r in rows if r['event'] != event]), 'incomplete')

    def test_progress_requires_two_clients_or_distinguished_expiry(self):
        cuts = [[i, 100*i, i] for i in range(1, 6)]
        auto = [dict(event='start', fault=None),
                dict(event='ms140_transition_auto_started', boundary=cuts[0], fault_unset=True, active_slots=[0, 1]),
                dict(event='ms140_transition_auto_verified', status='verified', boundary=cuts[2],
                     manual_progress_commands=0, automatic_polls=1),
                dict(event='ms140_transition_auto_active', boundary=cuts[2], plan='indexed', generation=2),
                dict(event='ms140_transition_auto_update', boundary=cuts[3], protected_pin=True,
                     indexed_view_verified=True, slots=[0, 1])]
        lag = [dict(event='ms140_transition_lag_pending', ack_status='pending', boundary=cuts[3]),
               dict(event='ms140_transition_lag_cancelled', head_before_d=cuts[3], source_cut_held=400,
                    reason='capacity', status='cancelled', d_queued=cuts[4], response_elapsed_ms=2000),
               dict(event='ms140_transition_lag_result', slot0_status='Tail', slot0_boundary=cuts[4],
                    slot1_error='RS_CURSOR_EXPIRED', slot1_pull_error='RS_CURSOR_EXPIRED',
                    only_disconnected_expired=True, response_elapsed_ms=2000)]
        lag[0].update(grace_ack_status='pending', grace_ack_boundary=cuts[1], snapshot_request=2, grace_request=3)
        lag[1].update(acknowledged_boundary=cuts[1], snapshot_request_before_retry=2, grace_request_before_retry=3,
                      snapshot_last_before_retry=1, grace_last_before_retry=2, snapshot_last_after_a=2, grace_last_after_a=2)
        lag[2].update(slot2_status='Tail', slot2_boundary=cuts[4], slot0_request=6, slot2_request=6, slot0_last=5, slot2_last=5)
        def verified_marker(suffix, index=1, **fields):
            return dict(event='ms140_transition_verified_' + suffix, operation=2,
                        pin_boundary=cuts[0], boundary=cuts[index], active_generation=1, **fields)
        cold = [verified_marker('before_crash', ack_status='pending'),
                verified_marker('cold', status='pending', protection=dict(pin_cut=100, cuts=[100, 200], acknowledged=[100, None, None]), volatile_verification_invalidated=True),
                verified_marker('reject_unverified', status='rejected'),
                verified_marker('catchup', 2, mapping=2, distinct_from_a=True),
                verified_marker('active', 2, plan='indexed', generation=2, protected_pin=True, elapsed_ms=20000)]
        for case, markers, slots, length in [('auto-progress', auto, (0, 1), 4), ('lag-grace', lag, (0, 2), 5),
                                             ('verified-cold', cold, (0,), 3)]:
            rows = fixture()
            for row in rows:
                if row['event'] in ('ms140_case', 'ms140_case_complete'):
                    row.update(campaign='transitions', case=case)
            for cut in cuts[:length]:
                for slot in slots:
                    rows[-1:-1] = [dict(event='ms140_client_frame', kind=k) for k in ('begin', 'rows', 'end')]
                    rows[-1:-1] = [dict(event='ms140_client_bags', slot=slot, boundary=cut, bags={}),
                                   dict(event='ms140_combined_applied', slot=slot, boundary=cut)]
            rows[-1:-1] = markers
            status = lambda r: report.reduce_case(r, 'transitions', case, PINS)['status']
            self.assertEqual(status(rows), 'observed')
            for marker in markers:
                self.assertEqual(status([r for r in rows if r is not marker]), 'incomplete')
            if case == 'auto-progress':
                auto[2]['manual_progress_commands'] = 1
            elif case == 'verified-cold':
                cold[2]['status'] = 'active'
            else:
                lag[1]['response_elapsed_ms'] = lag[2]['response_elapsed_ms'] = 2001
            self.assertEqual(status(rows), 'incomplete')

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

    def test_peak_and_budget_reconciliation(self):
        rows = fixture()
        close = next(r for r in rows if r['event'] == 'ms140_store_close')
        close['mutations'][0]['after']['private'] = 48 << 20
        close['inventory']['private'] = 48 << 20
        close['stats']['live_bytes'] = 48 << 20
        self.assertIn('close accounting mismatch', self.check_case(rows)['issues'])
        for budget in (dict(total=0, product=0, control=0, cleanup=0, refused=0),
                       dict(total=0, product=1, control=0, cleanup=0, refused=0),
                       dict(total=1, product=0, control=1, cleanup=2, refused=0),
                       dict(total=89, product=0, control=89, cleanup=0, refused=0)):
            rows = fixture()
            next(r for r in rows if r['event'] == 'ms140_store_close')['stats']['request_budget'] = budget
            self.assertIn('request budget mismatch', self.check_case(rows)['issues'])

    def test_pending_prefix_is_not_double_counted(self):
        rows = fixture()
        mutation = copy.deepcopy(next(r for r in rows if r['event'] == 'ms140_store_close')['mutations'][0])
        rows.insert(-1, {'event': 'ms140_pending_mutations', 'truncated': False, 'mutations': [mutation]})
        result = self.check_case(rows)
        self.assertEqual(result['object_mutations']['success'], 1)
        self.assertEqual(result['status'], 'incomplete')
        rows[-2]['mutations'] = []
        self.assertIn('pending mutation trace mismatch', self.check_case(rows)['issues'])

    def test_new_campaign_evidence_and_negative_controls(self):
        def check(campaign, case, extra):
            rows = fixture()
            for row in rows:
                if row['event'] in ('ms140_case', 'ms140_case_complete'):
                    row.update(campaign=campaign, case=case)
            rows[-1:-1] = extra
            return rows
        start, end, seed, tail = [1, 10, 1], [2, 20, 2], [1, 40, 3], [2, 50, 4]
        lineage = check('lineage', 'idle_timeout', [
            *[dict(event='ms140_applied', boundary=cut) for cut in (start, end, seed, tail)],
            dict(event='ms140_lineage_pending_envelope', acknowledged=start, pending=end),
            dict(event='ms140_lineage_before_loss', boundary=end, gap_commit=30, confirmed=20),
            dict(event='ms140_lineage_fault_hit', reason='idle_timeout', inactive=True, boundary=end, gap_commit=30, confirmed=20),
            dict(event='ms140_lineage_old_head', owner_excluded=True, elapsed_ns=1, boundary=end,
                 gap_commit=30, confirmed=20, pre_loss_acknowledged_boundary=start, unacknowledged_boundary=end,
                 protection=dict(pin_cut=10, cuts=[10, 20], acknowledged=[10, None, None]),
                 old_inventory={'private': 3}, old_store='private-old', old_key_survived=True),
            dict(event='ms140_lineage_fixture_slot_disposed', scope='isolated-fixture-teardown', slot='wfslot',
                 reason='idle_timeout', confirmed=20, owner_excluded=True, system_identity='private'),
            dict(event='ms140_lineage_rebootstrap', mode='same-postgres-new-store', same_postgres_system=True,
                 initial=seed, following=tail, old_cursor_refused=True, sql_query=1, slot_recreated='wfslot',
                 protection=dict(pin_cut=40, cuts=[50], acknowledged=[50, None, None]),
                 old_store='private-old', new_store='private-new', system_identity='private',
                 gap_commit=30, gap_commit_in_seed=True, old_key_survived=True,
                 new_key_survived_through_close=True, inspect_elapsed_ns=1)])
        lineage = [r for r in lineage if r['event'] != 'ms140_applied' or 'boundary' in r]
        next(r for r in lineage if r['event'] == 'fixture_pin')['bucket'] = 'private-old'
        index = next(i for i, r in enumerate(lineage) if r['event'] == 'ms140_store_close')
        new, last = (copy.deepcopy(lineage[index]) for _ in range(2))
        new.update(installation='successor', store='private-new', prior_count=1, prior_bytes=3)
        last['mutations'] = []
        new['stats']['request_budget'].update(total=2, product=2)
        last['stats']['request_budget'].update(total=3, product=2, control=1)
        opened = dict(event='ms140_store_open', installation='successor', store='private-new',
                      predecessor='private-old', inventory={})
        lineage[index+1:index+1] = [opened, new, last]
        observe = lambda r: report.reduce_case(r, 'lineage', 'idle_timeout', PINS)
        self.assertEqual(observe(lineage)['observed_highs'], dict(peak_count=2, peak_bytes=6, requests=3))
        self.assertEqual(observe(lineage)['final_objects'], 2)
        for event, key, value in [('ms140_lineage_old_head', 'pre_loss_acknowledged_boundary', end),
                                  ('ms140_lineage_rebootstrap', 'system_identity', 'different'),
                                  ('ms140_lineage_rebootstrap', 'new_store', 'private-old'),
                                  ('ms140_lineage_rebootstrap', 'new_key_survived_through_close', False),
                                  ('ms140_lineage_rebootstrap', 'gap_commit', 31),
                                  ('ms140_lineage_rebootstrap', 'inspect_elapsed_ns', 20_000_000_001),
                                  ('fixture_pin', 'bucket', 'other'),
                                  ('ms140_lineage_fixture_slot_disposed', 'owner_excluded', False)]:
            broken = copy.deepcopy(lineage)
            next(r for r in broken if r['event'] == event)[key] = value
            self.assertEqual(observe(broken)['status'], 'incomplete')
        foreign = copy.deepcopy(lineage)
        foreign_boot = next(r for r in foreign if r['event'] == 'ms140_lineage_rebootstrap')
        foreign_boot.update(mode='foreign-postgres', same_images=True, reason='idle_timeout')
        foreign = [r for r in foreign if r['event'] != 'ms140_applied' or r.get('boundary') in (seed, tail)]
        for row in foreign:
            if row['event'] in ('ms140_case', 'ms140_case_complete'):
                row['case'] = 'idle_timeout-new-source'
        foreign_check = lambda: report.reduce_case(foreign, 'lineage', 'idle_timeout-new-source', PINS)
        self.assertNotIn('successor protection or continuation mismatch', foreign_check()['issues'])
        foreign_boot['gap_commit_in_seed'] = True
        projection = next(r for r in foreign_check()['observations'] if r['event'] == 'ms140_lineage_rebootstrap')
        self.assertNotIn('gap_commit_in_seed', projection)
        self.assertTrue(projection['same_images'])
        foreign_boot['inspect_elapsed_ns'] = -1
        self.assertIn('successor protection or continuation mismatch', foreign_check()['issues'])
        for key, value in [('peak_count', 767), ('peak_bytes', (48 << 20) - 3),
                           ('request_budget', dict(total=0, control=0, product=0, cleanup=0, refused=0))]:
            broken = copy.deepcopy(lineage)
            broken[lineage.index(new)]['stats'][key] = value
            self.assertEqual(observe(broken)['status'], 'incomplete')
        pending = copy.deepcopy(lineage)
        old_mutations = copy.deepcopy(next(r for r in pending if r['event'] == 'ms140_store_close')['mutations'])
        new_mutations = copy.deepcopy(new['mutations'])
        pending[-1:-1] = [dict(event='ms140_pending_mutations', installation='predecessor', store='private-old', truncated=False, mutations=old_mutations),
                          dict(event='ms140_pending_mutations', installation='successor', store='private-new', truncated=False, mutations=new_mutations)]
        result = observe(pending)
        self.assertEqual(result['status'], 'incomplete')
        self.assertNotIn('pending mutation trace mismatch', result['issues'])
        self.assertEqual(result['object_mutations']['success'], 2)
        pending[-2]['mutations'] = []
        self.assertIn('pending mutation trace mismatch', observe(pending)['issues'])
        self.assertEqual(observe([r for r in lineage if r is not opened])['status'], 'incomplete')
        self.assertEqual(observe([r for r in lineage if r is not last])['status'], 'incomplete')
        direct = check('direct', 'direct-pin-cold', [
            *[r for i in range(1, 5) for r in (
                dict(event='ms140_direct_receipt', sequence=i, parent=i, cut=i+1, xid=1, replayable=True),
                dict(event='ms140_direct_results', cut=i+1))],
            dict(event='ms140_direct_protection'),
            dict(event='ms140_direct_missing_required_object', status=403, writes_during_failure=0, deletes_during_failure=0),
            dict(event='ms140_direct_recovered', boundaries=[3, 4, 5], final_token_present=True, pin_released=True)])
        reclaim = check('reclaim', 'failed-aged-delete-recovery', [
            dict(event='ms140_reclaim_sentinels_staged', eligible=['private'], newer='other', objects=256),
            dict(event='ms140_reclaim_delete_failed', eligible=['private'], failed_keys=['private'], attempts=1, objects_before=256, objects_after_failure=256),
            dict(event='ms140_reclaim_cleanup', objects=1, removed=1),
            dict(event='ms140_reclaim_recovery_interrupted', site='owner-durable', mode='inspect-stale'),
            dict(event='ms140_reclaim_low_drain', continuation='Low', ready_tail_before=896, ready_tail_after=709),
            dict(event='ms140_reclaim_cold', source_disabled=True, predecessor_excluded=True, elapsed_ns=1),
            dict(event='ms140_reclaim_low_reopen', continuation='Low', ready_tail=328),
            dict(event='ms140_reclaim_first_update', before=[1], after=[2], consumer=[2], protected=[1]),
            dict(event='ms140_reclaim_settled', objects=1, bytes=3, reclaimed=['private'], retained_newer='other')])
        close = next(r for r in reclaim if r['event'] == 'ms140_store_close')
        close['stats']['failed_deletes'] = 1
        close['mutations'].append(dict(method='DELETE', keys=['private'], before={'private': 3}, after={'private': 3},
                                       started_ns=3, ended_ns=4, outcome='response', delivery='delivered', status=403))
        close['mutations'].append(dict(method='DELETE', keys=['private'], before={'private': 3}, after={'private': None},
                                       started_ns=5, ended_ns=6, outcome='response', delivery='delivered', status=204))
        close['mutations'].append(dict(method='PUT', keys=['other'], before={'other': None}, after={'other': 3},
                                       started_ns=7, ended_ns=8, outcome='response', delivery='delivered', status=200))
        close['inventory'] = {'other': 3}
        close['stats'].update(peak_count=2)
        # The first normal drain precedes the injected failure; closes are incremental.
        initial_close = copy.deepcopy(close)
        initial_close['mutations'] = initial_close['mutations'][:1]
        initial_close['inventory'] = {'private': 3}
        initial_close['stats'].update(live_count=1, live_bytes=3, failed_deletes=0)
        close['mutations'] = close['mutations'][1:]
        close['stats']['request_budget'].update(total=4, product=4)
        reclaim.insert(reclaim.index(close), initial_close)
        for campaign, case, rows, required in [
            ('lineage', 'idle_timeout', lineage, 'ms140_lineage_fault_hit'),
            ('direct', 'direct-pin-cold', direct, 'ms140_direct_missing_required_object'),
            ('reclaim', 'failed-aged-delete-recovery', reclaim, 'ms140_reclaim_delete_failed')]:
            with self.subTest(campaign=campaign):
                result = report.reduce_case(rows, campaign, case, PINS)
                self.assertEqual(result['status'], 'observed', result['issues'])
                self.assertNotIn('private', str(result))
                self.assertEqual(report.reduce_case([r for r in rows if r['event'] != required], campaign, case, PINS)['status'], 'incomplete')
        for key, method, size, before, code in [('private', 'PUT', 0, None, 200), ('other', 'DELETE', None, 3, 204)]:
            broken = copy.deepcopy(reclaim)
            final = [r for r in broken if r['event'] == 'ms140_store_close'][-1]
            final['mutations'].append(dict(method=method, keys=[key], before={key: before}, after={key: size},
                                           started_ns=9, ended_ns=10, outcome='response', delivery='delivered', status=code))
            inv = final['inventory']
            if size is None:
                del inv[key]
            else:
                inv[key] = size
            final['stats'].update(live_count=len(inv), live_bytes=sum(inv.values()))
            self.assertEqual(report.reduce_case(broken, 'reclaim', 'failed-aged-delete-recovery', PINS)['status'], 'incomplete')
        broken = copy.deepcopy(reclaim)
        [r for r in broken if r['event'] == 'ms140_store_close'][0]['stats']['failed_deletes'] = 1
        self.assertEqual(report.reduce_case(broken, 'reclaim', 'failed-aged-delete-recovery', PINS)['status'], 'incomplete')
        broken = copy.deepcopy(reclaim)
        [r for r in broken if r['event'] == 'ms140_store_close'][-1]['mutations'][0]['status'] = 200
        self.assertEqual(report.reduce_case(broken, 'reclaim', 'failed-aged-delete-recovery', PINS)['status'], 'incomplete')

    def test_duplicate_case_and_wrong_order(self):
        rows = fixture()
        result = report.reduce_campaign(rows + copy.deepcopy(rows), 'application', PINS)
        self.assertFalse(result['campaign_complete'])
        self.assertIn('fixture identity reused or missing', result['cases'][1]['issues'])
        self.assertIn('case identity missing or mismatched', result['cases'][1]['issues'])


if __name__ == '__main__':
    unittest.main()
