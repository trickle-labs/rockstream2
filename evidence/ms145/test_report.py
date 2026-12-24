"""Offline unit tests for the MS-145 sanitized evidence reducer and hypothesis classifier."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

REPORT_PATH = Path(__file__).resolve().with_name('report.py')
spec = importlib.util.spec_from_file_location('ms145_report', REPORT_PATH)
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)


def _proxy_counters(put_reqs, get_reqs, list_reqs, put_bytes, other_bytes=1000, peak_obj=14, peak_bytes=200_000):
    total = put_reqs + get_reqs + list_reqs + 10
    return {
        'live_count': min(peak_obj, 10),
        'live_bytes': min(peak_bytes, 100_000),
        'peak_count': peak_obj,
        'peak_bytes': peak_bytes,
        'request_budget': {'total': total, 'product': total - 10, 'control': 10, 'cleanup': 2, 'refused': 0},
        'operations': {
            'GET': {'requests': get_reqs, 'request_bytes': 0, 'response_bytes': get_reqs * 128},
            'HEAD': {'requests': 2, 'request_bytes': 0, 'response_bytes': 0},
            'LIST': {'requests': list_reqs, 'request_bytes': 0, 'response_bytes': list_reqs * 256},
            'PUT': {'requests': put_reqs, 'request_bytes': put_bytes, 'response_bytes': 0},
            'DELETE': {'requests': 4, 'request_bytes': 0, 'response_bytes': 0},
            'MULTI_DELETE': {'requests': 4, 'request_bytes': other_bytes, 'response_bytes': 0},
        },
    }


def _build_fixture_rows(
    arm,
    pair,
    *,
    commit_to_read_ms=200.0,
    commit_to_client_ms=225.0,
    work_worker_cpu_s=0.40,
    head_bytes_per_tx=1000,
    work_put_bytes=40_000,
    work_proxy_reqs=400,
    inspect_stale_ms=250.0,
    offline_drain_ms=300.0,
    age_wait_ms=1205.0,
    resume_ms=350.0,
    activation_work=20_000_000,
    post_drain_wal_ids=10,
    settled_objects=10,
    schedule_miss_ns=5_000_000,
    shift_origin_w2=0,
    omit_d1_change=False,
    omit_large_d1_hidden=False,
    early_b_delivery=False,
    drop_recovery=False,
):
    case = f'{arm}-{pair}'
    fid = f'{arm}{pair}' + '0' * (32 - len(f'{arm}{pair}'))
    bucket = f'bucket-{arm}-{pair}'
    prefix = f'ms140-v2/{bucket}/'
    rows = []
    clock = 10_000_000_000

    def emit(event, **kw):
        nonlocal clock
        clock += 1_000_000
        rows.append({'event': event, 'ns': clock, **kw})

    emit(
        'fixture_start',
        fixture_id=fid,
        case='ms140',
        count=5,
        daemon_id='5cfbcc23-d323-498f-a0bd-d841b48ff27a',
        image='pgsty/silo@sha256:' + 'c' * 64,
        revision='a' * 40,
        binary_sha256='b' * 64,
    )
    emit(
        'fixture_pin',
        silo={'fixture_id': fid},
        silo_image='pgsty/silo@sha256:' + 'c' * 64,
        source_revision='a' * 40,
        source_tree_sha256='d' * 64,
        binary_sha256='b' * 64,
        postgresql_settings_sha256='e' * 64,
        postgresql_version='180007',
        max_requests=8192,
        object_ceiling=768,
        byte_ceiling=48 << 20,
        starting_inventory={},
    )
    emit('ms145_case', case=case, arm=arm, pair=pair, campaign='ms145')
    emit('ms145_start', arm=arm, pair=pair, query=4)

    # Track cumulative proxy counters cleanly across phases.
    c_put, c_get, c_list, c_put_bytes = 0, 0, 0, 0
    worker_cpu = 0.0
    worker_pid = 1000 + pair

    def fmt_cpu(sec):
        mins = int(sec // 60)
        rem = sec - mins * 60
        return f'{mins:02d}:{rem:05.2f}'

    def emit_measure(phase, window, *, segment=None, d_put=0, d_get=0, d_list=0, d_put_b=0, d_cpu=0.0):
        nonlocal c_put, c_get, c_list, c_put_bytes, worker_cpu
        c_put += d_put
        c_get += d_get
        c_list += d_list
        c_put_bytes += d_put_b
        worker_cpu += d_cpu
        payload = dict(
            arm=arm,
            pair=pair,
            phase=phase,
            window=window,
            monotonic_ns=clock + 1_000_000,
            supervisor_cpu_seconds=0.1,
            supervisor_process_peak_rss=10_000_000,
            object_counters=_proxy_counters(c_put, c_get, c_list, c_put_bytes),
            process_roles={
                'worker': {'pid': worker_pid, 'ppid': 1, 'cpu_time': fmt_cpu(worker_cpu), 'rss_kib': 50_000},
                'postgres_postmaster': {'pid': 900, 'ppid': 1, 'cpu_time': '00:01.00', 'rss_kib': 40_000},
                'silo_cgroup': 'usage_usec 500000\n104857600\n',
            },
        )
        if segment is not None:
            payload['segment'] = segment
        emit('ms145_measure', **payload)

    def emit_telemetry(phase, window, index, head_bytes, copied):
        emit(
            'ms145_telemetry',
            arm=arm,
            pair=pair,
            phase=phase,
            window=window,
            index=index,
            activation_work=activation_work,
            lifecycle_status='active',
            lifecycle_operation=2,
            status_access={'copied_images': copied, 'affected_keys': 2, 'probes': 4, 'visits': 6},
            head_serialized_bytes=head_bytes,
            source_map_accesses=10,
            recovery_source_rows=0,
            recovery_result_rows=0,
            last_compacted='01K00000000000000000000001',
            delivery_record_bytes=1024,
            delivery_versions=2,
            delivery_history_bytes=512,
            delivery_metadata_bytes=256,
            delivery_live=1,
        )

    seed_images = 31 if arm == 'large' else 5
    emit_measure('warmup_start', 0)
    emit('ms145_control', slot=0, operation='register', request=1, latency_ns=20_000_000, success=True)
    emit('ms145_signed_page', slot=0, boundary=[1, 100, 0], rows=[], interrupted=False)
    emit('ms145_applied', slot=0, boundary=[1, 100, 0], duplicate=False, snapshot=True, client_bag_verified=True, rows=[])
    emit('ms145_unit_bytes', slot=0, boundary=[1, 100, 0], encoded_json_bytes=256, duplicate=False, snapshot=True)
    emit('ms145_control', slot=0, operation='ack', request=2, latency_ns=15_000_000, success=True)
    emit_telemetry('warmup', 0, None, 2000, seed_images)
    emit_measure('warmup_end', 0, d_put=20, d_get=80, d_list=10, d_put_b=15_000, d_cpu=0.10)

    origin_ns = 100_000_000_000
    emit(
        'ms145_warmup',
        arm=arm,
        pair=pair,
        elapsed_ns=2_500_000_000,
        origin_ns=origin_ns,
        cut=100,
        seed_images=seed_images,
        init_ready_ns=800_000_000,
        scan_build_ns=300_000_000,
        indexed_replace_ns=350_000_000,
        initial_snapshot_ns=150_000_000,
        initial_sales=report.EXPECTED_SEED_SALES,
        initial_q4=report.EXPECTED_SEED_Q4,
    )

    head_bytes = 2000
    cut = 100
    seq = 1
    req_id = 2
    mutations = []
    wal_counter = 1

    # Distribute work_proxy_reqs / work_put_bytes / work_worker_cpu_s across 4 work segments.
    seg_put = max(4, work_proxy_reqs // 16)
    seg_get = max(10, (work_proxy_reqs - 4 * seg_put - 40) // 4)
    seg_list = 10
    seg_put_bytes = work_put_bytes // 4
    seg_cpu = work_worker_cpu_s / 4.0

    for window in (1, 2, 3):
        prev_wal_keys = [f'{prefix}wal/{wal_counter - 1:020}.sst'] if wal_counter > 1 else []
        start_inv = {k: 4096 for k in prev_wal_keys}
        start_inv[f'{prefix}manifest/00000000000000000001.manifest'] = 2048
        emit_measure('work_start', window, segment=1 if window == 3 else None)

        written_wals = []
        for index, (label, mut_count) in enumerate(report.WINDOW_LABELS[window]):
            offset_s = report.WINDOW_OFFSETS[window][index]
            tx_origin = origin_ns + (shift_origin_w2 if window == 2 else 0)
            target_ns = tx_origin + offset_s * 1_000_000_000
            offered_ns = target_ns + schedule_miss_ns
            cut += 10
            seq += 1
            head_bytes += head_bytes_per_tx
            wal_key = f'{prefix}wal/{wal_counter:020}.sst'
            wal_counter += 1
            written_wals.append(wal_key)
            mutations.append({
                'method': 'PUT', 'outcome': 'response', 'delivery': 'delivered', 'status': 200,
                'keys': [wal_key], 'request_bytes': 4096,
                'before': {wal_key: None}, 'after': {wal_key: 4096},
                'started_ns': clock, 'ended_ns': clock + 100,
            })

            exp_sales, exp_q4 = report.expected_bags_for_cut(arm, label)
            if label == 'D1' and omit_d1_change:
                exp_sales = [[['South', 1, '700'], 1]]
            if label == 'D1' and arm == 'large' and omit_large_d1_hidden:
                exp_sales, exp_q4 = report.EXPECTED_SEED_SALES, report.EXPECTED_SEED_Q4
            images = seed_images + (1 if label == 'D1' else 0)

            emit(
                'ms145_transaction',
                arm=arm,
                pair=pair,
                window=window,
                index=index,
                label=label,
                origin_ns=tx_origin,
                target_offset_s=offset_s,
                target_ns=target_ns,
                offered_ns=offered_ns,
                schedule_miss_ns=schedule_miss_ns,
                mutations=mut_count,
                images=images,
                cut=cut,
                sequence=seq,
                source_capture_ns=5_000_000,
                offer_to_verified_read_ns=int(commit_to_read_ms * 1e6),
                source_commit_unix_ns=1_700_000_000_000_000_000,
                verified_read_unix_ns=1_700_000_000_000_000_000 + int(commit_to_read_ms * 1e6),
                commit_to_read_ns=int(commit_to_read_ms * 1e6),
                sales_bag=exp_sales,
                q4_bag=exp_q4,
            )

            if window == 3 and index == 1:
                if early_b_delivery:
                    req_id += 1
                    emit('ms145_signed_page', slot=0, boundary=[seq, cut, seq], rows=[], interrupted=False)
                    emit('ms145_applied', slot=0, boundary=[seq, cut, seq], duplicate=False, snapshot=False, client_bag_verified=True, rows=[])
                    emit('ms145_unit_bytes', slot=0, boundary=[seq, cut, seq], encoded_json_bytes=200, duplicate=False, snapshot=False)
                    emit('ms145_control', slot=0, operation='ack', request=req_id, latency_ns=10_000_000, success=True)
                    emit(
                        'ms145_delivery',
                        arm=arm, pair=pair, window=window, index=index, label=label, slot=0,
                        after_recovery=False,
                        offer_to_client_ns=int(commit_to_client_ms * 1e6),
                        client_unix_ns=1_700_000_000_000_000_000 + int(commit_to_client_ms * 1e6),
                        commit_to_client_ns=int(commit_to_client_ms * 1e6),
                    )
                emit_telemetry('pre_kill', window, index, head_bytes, images)
                emit_measure('work_end', window, segment=1, d_put=seg_put, d_get=seg_get, d_list=seg_list, d_put_b=seg_put_bytes, d_cpu=seg_cpu)
                emit_measure('recovery_start', window)
                if not drop_recovery:
                    emit('manual_stop', requests=100, before=100)
                    emit('worker_exit_sample', peak_rss_bytes=90_000_000, cpu_seconds=0.8, elapsed_seconds=28.0)
                    emit('drain_result', continuation='Low', ready_tail=709)
                    worker_pid += 100
                    worker_cpu = 0.0
                    head_bytes = 0
                    emit_telemetry('resume', window, index, head_bytes, images)
                if not early_b_delivery:
                    req_id += 1
                    emit('ms145_signed_page', slot=0, boundary=[seq, cut, seq], rows=[], interrupted=False)
                    emit('ms145_applied', slot=0, boundary=[seq, cut, seq], duplicate=False, snapshot=False, client_bag_verified=True, rows=[])
                    emit('ms145_unit_bytes', slot=0, boundary=[seq, cut, seq], encoded_json_bytes=200, duplicate=False, snapshot=False)
                    emit('ms145_control', slot=0, operation='ack', request=req_id, latency_ns=10_000_000, success=True)
                    emit(
                        'ms145_delivery',
                        arm=arm, pair=pair, window=window, index=index, label=label, slot=0,
                        after_recovery=True,
                        offer_to_client_ns=int(commit_to_client_ms * 1e6),
                        client_unix_ns=1_700_000_000_000_000_000 + int(commit_to_client_ms * 1e6),
                        commit_to_client_ns=int(commit_to_client_ms * 1e6),
                    )
                if not drop_recovery:
                    emit(
                        'ms145_recovery',
                        arm=arm, pair=pair, window=window, cut=cut,
                        kill_drain_ns=20_000_000,
                        inspect_stale_ns=int(inspect_stale_ms * 1e6),
                        offline_drain_ns=int(offline_drain_ms * 1e6),
                        age_wait_ns=int(age_wait_ms * 1e6),
                        resume_ns=int(resume_ms * 1e6),
                        inspect_plus_resume_ns=int((inspect_stale_ms + resume_ms) * 1e6),
                        total_ex_age_wait_ns=int((inspect_stale_ms + offline_drain_ms + resume_ms) * 1e6),
                        total_wall_ns=int((inspect_stale_ms + offline_drain_ms + age_wait_ms + resume_ms) * 1e6),
                        activation_work=activation_work,
                        completed_before_d1=True,
                        d1_headroom_ns=2_000_000_000,
                        post_drain_wal_ids=post_drain_wal_ids,
                    )
                emit(
                    'ms145_telemetry',
                    arm=arm, pair=pair, phase='post_recovery_ack', window=window, index=index,
                    activation_work=activation_work, lifecycle_status='active', lifecycle_operation=2,
                    status_access={'copied_images': 0, 'affected_keys': 28 if arm == 'large' else 2, 'probes': 99, 'visits': 99},
                    head_serialized_bytes=head_bytes, source_map_accesses=10,
                    recovery_source_rows=0, recovery_result_rows=0,
                    last_compacted='01K00000000000000000000001',
                    delivery_record_bytes=1024, delivery_versions=2,
                    delivery_history_bytes=512, delivery_metadata_bytes=256, delivery_live=1,
                )
                emit_measure('recovery_end', window, d_put=15, d_get=60, d_list=12, d_put_b=12_000)
                emit_measure('idle_start', window)
                emit_measure('idle_end', window, d_put=0, d_get=10, d_list=2, d_put_b=0)
                emit_measure('work_start', window, segment=2)
                continue

            req_id += 1
            emit('ms145_signed_page', slot=0, boundary=[seq, cut, seq], rows=[], interrupted=False)
            emit('ms145_applied', slot=0, boundary=[seq, cut, seq], duplicate=False, snapshot=False, client_bag_verified=True, rows=[])
            emit('ms145_unit_bytes', slot=0, boundary=[seq, cut, seq], encoded_json_bytes=200, duplicate=False, snapshot=False)
            emit('ms145_control', slot=0, operation='ack', request=req_id, latency_ns=10_000_000, success=True)
            emit(
                'ms145_delivery',
                arm=arm, pair=pair, window=window, index=index, label=label, slot=0,
                after_recovery=False,
                offer_to_client_ns=int(commit_to_client_ms * 1e6),
                client_unix_ns=1_700_000_000_000_000_000 + int(commit_to_client_ms * 1e6),
                commit_to_client_ns=int(commit_to_client_ms * 1e6),
            )
            if window == 3 and index == 2:
                emit(
                    'ms145_first_cold_update',
                    arm=arm, pair=pair, window=window, cut=cut,
                    offer_to_verified_read_ns=int(commit_to_read_ms * 1e6),
                    commit_to_read_ns=int(commit_to_read_ms * 1e6),
                    offer_to_client_ns=int(commit_to_client_ms * 1e6),
                    commit_to_client_ns=int(commit_to_client_ms * 1e6),
                )
            emit_telemetry('transaction', window, index, head_bytes, images)

        if window == 2:
            req_id += 1
            emit('ms145_control', slot=0, operation='renew', request=req_id, latency_ns=12_000_000, success=True)

        emit_measure('work_end', window, segment=2 if window == 3 else None,
                     d_put=seg_put, d_get=seg_get, d_list=seg_list, d_put_b=seg_put_bytes, d_cpu=seg_cpu)
        emit_measure('drain_start', window)

        # Simulate WAL deletion + settled inventory + compaction L0 disappearance.
        reclaimed = list(written_wals[:-1])
        removed_keys = prev_wal_keys + reclaimed
        if window >= 2:
            old_l0_key = f'{prefix}compacted/01K0000000000000000000000{window - 1}.sst'
            removed_keys.append(old_l0_key)
        for k in removed_keys:
            mutations.append({
                'method': 'DELETE', 'outcome': 'response', 'delivery': 'delivered', 'status': 204,
                'keys': [k], 'request_bytes': 0,
                'before': {k: 4096}, 'after': {k: None},
                'started_ns': clock, 'ended_ns': clock + 100,
            })

        sst_l0_id = f'01K0000000000000000000000{window}'
        sst_comp_id = f'01K0000000000000000000001{window}'
        end_inv = {
            written_wals[-1]: 4096,
            f'{prefix}manifest/{window:020}.manifest': 2048,
            f'{prefix}compactions/{window:020}.compactions': 1024,
            f'{prefix}compacted/{sst_l0_id}.sst': 8192,
            f'{prefix}compacted/{sst_comp_id}.sst': 16384,
        }
        for extra in range(max(0, settled_objects - len(end_inv))):
            end_inv[f'{prefix}gc/item-{extra}.boundary'] = 512
        protected = sorted(end_inv.keys())

        emit(
            'ms140_economics_reclamation',
            window=window,
            inventory_start=start_inv,
            retired_frontier=[f'{prefix}compacted/01K0000000000000000000000{window - 1}.sst'] if window >= 2 else [],
            written_wal=written_wals,
            previous_wal=prev_wal_keys,
            reclaimed_wal=reclaimed,
        )
        emit(
            'ms140_economics_references',
            window=window,
            highwaters={'wal_id': wal_counter, 'compactions_revision': window},
            replay_after_wal_id=wal_counter - 1,
            verified_suffix_files=1,
            protected=protected,
            inventory=end_inv,
            l0=[{'sst': {'id': sst_l0_id}}],
            compacted=[{'id': window, 'sst_views': [{'sst': {'id': sst_comp_id}}]}],
            gc={'l0_ids': [sst_l0_id]},
            delete_attempts_still_present=[],
            unreferenced={},
            eligible_ssts={},
            cutoff_ms=1_700_000_000_000,
        )
        emit_measure('drain_end', window, d_put=8, d_get=40, d_list=12, d_put_b=6000)
        emit('ms140_economics_debt', window=window, objects=len(end_inv), bytes=sum(end_inv.values()))
        emit('ms145_window', arm=arm, pair=pair, window=window, elapsed_ns=9_000_000_000,
             offered=4, published=4, inventory_before=start_inv, inventory_after=end_inv,
             settled={'objects': len(end_inv), 'bytes': sum(end_inv.values())})
        if window < 3:
            emit_measure('idle_start', window)
            emit_measure('idle_end', window, d_put=0, d_get=15, d_list=3, d_put_b=0)

    req_id += 1
    emit('ms145_control', slot=0, operation='cancel', request=req_id, latency_ns=15_000_000, success=True)
    emit('worker_exit_sample', peak_rss_bytes=92_000_000, cpu_seconds=0.4, elapsed_seconds=13.0)
    emit_measure('close', 3, d_put=2, d_get=4, d_list=0, d_put_b=1000)

    pg_cuts = [
        {'window': w, 'index': i, 'label': lbl, 'distinguishing': lbl in ('D1', 'D2'),
         'tx_us': 1100, 'tx_ms': 1.1, 'recompute_us': 420, 'recompute_ms': 0.42}
        for w in (1, 2, 3) for i, (lbl, _) in enumerate(report.WINDOW_LABELS[w])
    ]
    emit(
        'ms145_postgres_comparator',
        arm=arm, pair=pair,
        connection_mode='persistent_psql_unix_socket',
        index_created='orders_customer_id_idx',
        query_count=6,
        warm_cache_bias=True,
        guarantees='query_only_no_pi01_durability_or_delivery',
        cuts=pg_cuts,
        matched_10={
            'tx_ms': {'count': 10, 'min': 1.0, 'median': 1.1, 'max': 1.2, 'values': [1.1] * 10},
            'recompute_ms': {'count': 10, 'min': 0.4, 'median': 0.42, 'max': 0.5, 'values': [0.42] * 10},
        },
        distinguishing_2={
            'tx_ms': {'count': 2, 'min': 0.9, 'median': 1.0, 'max': 1.1, 'values': [0.9, 1.1]},
            'recompute_ms': {'count': 2, 'min': 0.4, 'median': 0.45, 'max': 0.5, 'values': [0.4, 0.5]},
        },
    )
    emit('ms145_complete', arm=arm, pair=pair, elapsed_ns=41_000_000_000,
         supervisor_cpu_seconds=0.5, supervisor_peak_rss=30_000_000,
         transactions=12, logical_mutations=42)
    emit('ms140_store_close', inventory=end_inv, stats=_proxy_counters(c_put, c_get, c_list, c_put_bytes),
         marker_puts=[], mutations=mutations, truncated=False)
    emit('silo_stop', returncode=0)
    emit('silo_teardown', removed=True)
    emit('silo_network_teardown', removed=True)
    emit('cleanup_verified', fixture_id=fid)
    emit('ms145_case_complete', case=case, arm=arm, pair=pair, campaign='ms145')
    return rows


def _build_campaign(small_params_by_pair, large_params_by_pair):
    all_rows = []
    for arm, pair in report.EXPECTED_SCHEDULE:
        params = (small_params_by_pair if arm == 'small' else large_params_by_pair)[pair]
        all_rows.extend(_build_fixture_rows(arm, pair, **params))
    return all_rows


class MS145ReportTests(unittest.TestCase):
    def test_classifier_h1_fixed_remote_dominance(self):
        small = {p: dict(commit_to_read_ms=200.0, commit_to_client_ms=225.0, work_worker_cpu_s=0.40,
                         head_bytes_per_tx=1000, work_put_bytes=40_000, work_proxy_reqs=400,
                         inspect_stale_ms=250.0, resume_ms=350.0, activation_work=20_000_000)
                 for p in range(3)}
        large = {p: dict(commit_to_read_ms=204.0, commit_to_client_ms=229.0, work_worker_cpu_s=0.41,
                         head_bytes_per_tx=1100, work_put_bytes=42_000, work_proxy_reqs=404,
                         inspect_stale_ms=260.0, resume_ms=360.0, activation_work=22_000_000)
                 for p in range(3)}
        result = report.reduce_campaign(_build_campaign(small, large), trace_sha256='0' * 64)
        self.assertTrue(result['campaign_complete'], result['campaign_issues'])
        self.assertEqual(result['classification']['verdict'], 'H1')
        self.assertEqual(result['pair_comparisons']['head_serialized_bytes']['delta_per_row_slope'], (12 * 100) / 26.0)

    def test_classifier_h2_warm_material_rise(self):
        small = {p: dict(commit_to_read_ms=200.0, commit_to_client_ms=225.0, work_worker_cpu_s=0.40,
                         head_bytes_per_tx=1000, work_put_bytes=40_000, work_proxy_reqs=400,
                         inspect_stale_ms=250.0, resume_ms=350.0, activation_work=20_000_000)
                 for p in range(3)}
        large = {p: dict(commit_to_read_ms=250.0, commit_to_client_ms=280.0, work_worker_cpu_s=0.55,
                         head_bytes_per_tx=2500, work_put_bytes=60_000, work_proxy_reqs=400,
                         inspect_stale_ms=400.0, resume_ms=500.0, activation_work=50_000_000)
                 for p in range(3)}
        result = report.reduce_campaign(_build_campaign(small, large), trace_sha256='1' * 64)
        self.assertTrue(result['campaign_complete'], result['campaign_issues'])
        self.assertEqual(result['classification']['verdict'], 'H2')

    def test_classifier_h3_split_regime(self):
        small = {p: dict(commit_to_read_ms=200.0, commit_to_client_ms=225.0, work_worker_cpu_s=0.40,
                         head_bytes_per_tx=1000, work_put_bytes=40_000, work_proxy_reqs=400,
                         inspect_stale_ms=250.0, resume_ms=350.0, activation_work=20_000_000)
                 for p in range(3)}
        # Warm stays flat (<10%), while head_serialized_bytes (+150%) and activation_work (+150%) rise materially.
        large = {p: dict(commit_to_read_ms=204.0, commit_to_client_ms=229.0, work_worker_cpu_s=0.42,
                         head_bytes_per_tx=2500, work_put_bytes=56_000, work_proxy_reqs=404,
                         inspect_stale_ms=350.0, resume_ms=480.0, activation_work=50_000_000)
                 for p in range(3)}
        result = report.reduce_campaign(_build_campaign(small, large), trace_sha256='2' * 64)
        self.assertTrue(result['campaign_complete'], result['campaign_issues'])
        self.assertEqual(result['classification']['verdict'], 'H3')

    def test_classifier_inconclusive_on_disagreeing_pair_signs(self):
        small = {p: dict(commit_to_read_ms=200.0, commit_to_client_ms=225.0, work_worker_cpu_s=0.40,
                         head_bytes_per_tx=1000, work_put_bytes=40_000, work_proxy_reqs=400,
                         inspect_stale_ms=250.0, resume_ms=350.0, activation_work=20_000_000)
                 for p in range(3)}
        # Pair 0 rises +40%, Pair 1 drops -20%, Pair 2 rises +30% -> disagreeing signs -> INCONCLUSIVE.
        large = {
            0: dict(commit_to_read_ms=280.0, commit_to_client_ms=295.0, work_worker_cpu_s=0.52,
                    head_bytes_per_tx=1100, work_put_bytes=41_000, work_proxy_reqs=400,
                    inspect_stale_ms=260.0, resume_ms=360.0, activation_work=21_000_000),
            1: dict(commit_to_read_ms=160.0, commit_to_client_ms=180.0, work_worker_cpu_s=0.35,
                    head_bytes_per_tx=1100, work_put_bytes=41_000, work_proxy_reqs=400,
                    inspect_stale_ms=260.0, resume_ms=360.0, activation_work=21_000_000),
            2: dict(commit_to_read_ms=260.0, commit_to_client_ms=275.0, work_worker_cpu_s=0.50,
                    head_bytes_per_tx=1100, work_put_bytes=41_000, work_proxy_reqs=400,
                    inspect_stale_ms=260.0, resume_ms=360.0, activation_work=21_000_000),
        }
        result = report.reduce_campaign(_build_campaign(small, large), trace_sha256='3' * 64)
        self.assertTrue(result['campaign_complete'], result['campaign_issues'])
        self.assertEqual(result['classification']['verdict'], 'INCONCLUSIVE')
        self.assertTrue(any('disagree' in r for r in result['classification']['reasons']))

    def test_reducer_negative_controls_fail_closed(self):
        base_small = {p: {} for p in range(3)}
        base_large = {p: {} for p in range(3)}

        cases = [
            ('omitted_change', base_small, {**base_large, 0: {'omit_d1_change': True}}, 'bag or image-count mismatch'),
            ('missing_hidden_state', base_small, {**base_large, 0: {'omit_large_d1_hidden': True}}, 'distinguishing cut D1 failed to diverge'),
            ('early_b_delivery', base_small, {**base_large, 0: {'early_b_delivery': True}}, 'cold recovery fault-delivery'),
            ('dropped_recovery', base_small, {**base_large, 0: {'drop_recovery': True}}, 'cold recovery fault-delivery'),
            ('schedule_lateness_101ms', {**base_small, 1: {'schedule_miss_ns': 101_000_000}}, base_large, 'schedule lateness'),
            ('shifted_origin_ns', {**base_small, 2: {'shift_origin_w2': 500_000_000}}, base_large, 'schedule lateness or origin_ns shift'),
            ('settlement_18_objects', base_small, {**base_large, 1: {'settled_objects': 18}}, 'settled ceiling violated'),
            ('low_709_wal_overflow', base_small, {**base_large, 2: {'post_drain_wal_ids': 22}}, 'cold recovery fault-delivery'),
        ]
        for name, s_params, l_params, expected_substring in cases:
            with self.subTest(control=name):
                res = report.reduce_campaign(_build_campaign(s_params, l_params), trace_sha256='f' * 64)
                self.assertFalse(res['campaign_complete'])
                self.assertEqual(res['classification']['verdict'], 'INCONCLUSIVE')
                joined = ' | '.join(res['campaign_issues'])
                self.assertIn(expected_substring, joined)

    def test_cli_json_and_markdown_output_is_sanitized(self):
        small = {p: {} for p in range(3)}
        large = {p: {'head_bytes_per_tx': 2500, 'work_put_bytes': 55_000, 'activation_work': 45_000_000} for p in range(3)}
        rows = _build_campaign(small, large)
        with tempfile.TemporaryDirectory() as tmp:
            trace = Path(tmp) / 'trace.jsonl'
            json_out = Path(tmp) / 'report.json'
            md_out = Path(tmp) / 'report.md'
            trace.write_text('\n'.join(json.dumps(r) for r in rows) + '\n', encoding='utf-8')
            report.main([str(trace), '--json-out', str(json_out), '--markdown-out', str(md_out)])
            parsed = json.loads(json_out.read_text(encoding='utf-8'))
            md = md_out.read_text(encoding='utf-8')
            self.assertTrue(parsed['campaign_complete'])
            self.assertEqual(parsed['classification']['verdict'], 'H3')
            self.assertEqual(len(parsed['provenance']['trace_sha256']), 64)
            # Sanitization check: no fixture IDs or bucket names leaked.
            raw_json = json_out.read_text(encoding='utf-8')
            self.assertNotIn('fixture_id', raw_json)
            self.assertNotIn('bucket-small-0', raw_json)
            self.assertIn('MS-145 Diagnostic Summary', md)
            self.assertIn('`H3`', md)
            self.assertIn('warm_cache_bias=True', md)


if __name__ == '__main__':
    unittest.main()
