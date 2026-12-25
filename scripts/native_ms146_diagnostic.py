"""Bounded 6-fixture Stage A matched MS-146 diagnostic driver + Stage B boundary screen (docs/planning/ms146.md §5)."""
import argparse
from contextlib import ExitStack, redirect_stdout
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import tempfile
import time

sys.dont_write_bytecode = True

from native_lifecycle_fixture import (
    DEFAULT_DAEMON,
    fixture,
)
from native_ms130_oracle import snapshot, verify_view
from native_ms140_costs import (
    DELIVERY_STATS,
    active_metadata,
    process_sample,
    settle,
)
from native_ms140_oracle import sales
import native_ms145_diagnostic as ms145

ROOT = Path(__file__).resolve().parents[1]

SCHEDULE = ms145.SCHEDULE
WINDOW_OFFSETS = ms145.WINDOW_OFFSETS
WINDOW_TRANSACTIONS = ms145.WINDOW_TRANSACTIONS
MAX_SCHEDULE_LATENESS_NS = ms145.MAX_SCHEDULE_LATENESS_NS
BOUNDARY_PREP_NS = ms145.BOUNDARY_PREP_NS
RECOVERY_DEADLINE_OFFSET_S = ms145.RECOVERY_DEADLINE_OFFSET_S
COLD_INSPECT_DEADLINE_NS = ms145.COLD_INSPECT_DEADLINE_NS
CAMPAIGN_TIMEOUT_S = ms145.CAMPAIGN_TIMEOUT_S
ADMISSION_MARGIN_S = ms145.ADMISSION_MARGIN_S
SMALL_SEED_ROWS = ms145.SMALL_SEED_ROWS
LARGE_SEED_ROWS = ms145.LARGE_SEED_ROWS
POST_DRAIN_WAL_IDS = ms145.POST_DRAIN_WAL_IDS
Q4_QUERY_INDEX = ms145.Q4_QUERY_INDEX
Q4_SQL = ms145.Q4_SQL

MS146_ACCESS_KEYS = (
    'head_serialized_bytes',
    'data_put_bytes',
    'data_commits',
    'control_serialized_bytes',
    'control_put_bytes',
    'control_commits',
)


def stage_b_binding_limits():
    """Return the exact code-enforced software/physical limits gating Stage B (~1,000 / ~10,000 rows)."""
    return {
        'highest_unmodified_verified_rows': 32,
        'first_binding_limit_rows': 33,
        'first_binding_limit_name': 'cdc::ROWS (32) / lifecycle::ROWS (32) / View MAX_CURRENT_ROWS (32) / Delivery image cap (32)',
        'stage_b_targets': {
            '1000_rows': {
                'admitted_unmodified': False,
                'blocking_limits': [
                    'cdc::ROWS = 32 (cdc.rs:17) refuses initial CDC bootstrap snapshot > 32 rows ("snapshot count")',
                    'lifecycle::ROWS = 32 (state/lifecycle.rs:10) caps current source images, preflight::Map32, and delivery image count at 32',
                    'MAX_TX_CHANGES = 32 (state.rs) caps single-transaction / bootstrap changes at 32',
                    'MAX_ROWS = 256 (state.rs) caps total source rows in State::restore_mode and decode_head',
                    'LIMITS.work = 100,000,000 (mod.rs, activation/counters budget; DELIVERY_LIMITS.work = 40,000,000 per kernel) projects exhaustion near ~441 images under eager recovery_tail + JoinCountEngine replay',
                    'MAX_BATCH_ROWS = 771 (recovery_tail.rs) caps single WriteBatch (Build start writes 1,000 b\'B\' puts + 0head = 1,001 > 771) and capture() (770)',
                ],
                'physical_ceilings_unchanged': '768 objects / 48 MiB / 384 MiB RSS / 64-68 WAL files / ONLINE_WAL 512 KiB / ONLINE_VERSIONS 8192',
            },
            '10000_rows': {
                'admitted_unmodified': False,
                'blocking_limits': [
                    'All 1,000-row limits above (cdc::ROWS = 32, lifecycle::ROWS = 32, MAX_ROWS = 256, MAX_BATCH_ROWS = 771, LIMITS.work = 100M / DELIVERY_LIMITS.work = 40M)',
                    'ONLINE_WAL = 512 KiB (recovery_budget.rs:24): single Build-start WriteBatch with 10,000 b\'B\' puts (~800 KiB+) exceeds 512 KiB WAL cap',
                    'ONLINE_VERSIONS = 8,192 (recovery_tail.rs): single Build + Activate/Cancel lifecycle writes 20,000 b\'B\' versions > 8,192',
                ],
                'physical_ceilings_unchanged': '768 objects / 48 MiB / 384 MiB RSS / 64-68 WAL files / ONLINE_WAL 512 KiB / ONLINE_VERSIONS 8192',
            },
        },
    }


def ms146_preflight():
    """Validate frozen Stage A constants (identical 5 vs 31->32 envelope, 10/21 Low/709 WAL IDs)."""
    base = ms145.ms145_preflight()
    base['format'] = 'ms146-v1'
    base['stage_b'] = stage_b_binding_limits()
    return base


def exercise_stage_a(run, base, proof, arm, pair):
    """Execute one fresh MS-146 Stage A fixture (Small or Large) with ROCKSTREAM_NATIVE_MS146=1."""
    if arm not in ('small', 'large') or type(pair) is not int or pair not in (0, 1, 2):
        raise ValueError(f'invalid MS-146 arm/pair: {(arm, pair)!r}')
    equal, require, record = base.equal, proof.require, proof.record
    preflight = ms146_preflight()
    run.ms140_sql = Q4_SQL
    run.ms140_target = 'sales'
    run.ms140_direct = False
    run.ms146 = True

    if arm == 'large':
        run.sql(ms145.seed_large_sql())

    commit_timestamps = run.sql('SHOW track_commit_timestamp') == 'on'
    require(commit_timestamps, 'track_commit_timestamp must be on')
    start_ns = time.monotonic_ns()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    record(
        'ms146_start',
        arm=arm,
        pair=pair,
        format='ms146-v1',
        query=Q4_QUERY_INDEX,
        preflight=preflight,
        warmup_start_ns=start_ns,
    )
    run.check_budget(20)

    def measure(phase, window, *, segment=None):
        current = resource.getrusage(resource.RUSAGE_SELF)
        bucket_stats = getattr(run.bucket, 'stats', None)
        payload = dict(
            arm=arm,
            pair=pair,
            phase=phase,
            window=window,
            monotonic_ns=time.monotonic_ns(),
            supervisor_cpu_seconds=current.ru_utime + current.ru_stime,
            supervisor_process_peak_rss=current.ru_maxrss,
            object_counters=bucket_stats() if bucket_stats else None,
            process_roles=process_sample(run),
        )
        if segment is not None:
            payload['segment'] = segment
        record('ms146_measure', **payload)

    def sample_telemetry(ask, phase, window, index=None):
        status = ask('status')
        stats = ask('stats')
        require(
            all(type(stats.get(key)) is int and stats[key] >= 0 for key in DELIVERY_STATS),
            'delivery accounting unavailable',
        )
        stats_access = stats.get('access')
        require(
            type(stats_access) is dict
            and all(
                type(stats_access.get(key)) is int and stats_access[key] >= 0
                for key in MS146_ACCESS_KEYS
            ),
            'ms146 byte counters unavailable',
        )
        status_access = status.get('access') if type(status) is dict else None
        require(
            type(status) is dict
            and type(status.get('activation_work')) is int
            and status['activation_work'] >= 0,
            'activation_work unavailable',
        )
        record(
            'ms146_telemetry',
            arm=arm,
            pair=pair,
            phase=phase,
            window=window,
            index=index,
            activation_work=status['activation_work'],
            lifecycle_status=status.get('status'),
            lifecycle_operation=status.get('operation'),
            status_access=status_access,
            source_map_accesses=stats_access.get('source_map_accesses'),
            recovery_source_rows=stats_access.get('recovery_source_rows'),
            recovery_result_rows=stats_access.get('recovery_result_rows'),
            last_compacted=stats.get('last_compacted'),
            **{key: stats_access[key] for key in MS146_ACCESS_KEYS},
            **{key: stats[key] for key in DELIVERY_STATS},
        )
        return status, stats

    measure('warmup_start', 0)
    previous_debt = None
    previous_unreferenced = None
    previous_eligible = None
    previous_pending = None
    prior_l0 = set()
    merged = False

    with tempfile.TemporaryDirectory(prefix='ms146-app-') as app_tmp:
        client_dir = Path(app_tmp) / 'client'
        client_dir.mkdir(mode=0o700)
        os.chmod(client_dir, 0o700)
        client = ms145.AppSubscription(0, run.ms140_credentials[0], client_dir, record)
        try:
            with ExitStack() as stack:
                init_t0 = time.monotonic_ns()
                ask, _ = stack.enter_context(run.process('init', fault='manual', kill=True))
                ready = ask()
                state = run.snapshot()
                equal(ready, {'ready': state['cut']})
                run.observe(ask, state)
                init_ready_ns = time.monotonic_ns() - init_t0

                expected_seed_rows = LARGE_SEED_ROWS if arm == 'large' else SMALL_SEED_ROWS
                require(
                    len(state['lineage']['images']) == expected_seed_rows,
                    f'expected {expected_seed_rows} seed images, got {len(state["lineage"]["images"])}',
                )
                initial_sales = sales(state)
                initial_q4 = snapshot(run.sql, Q4_QUERY_INDEX)

                scan_t0 = time.monotonic_ns()
                equal(ask(f"build 1 0 {state['cut']}")['status'], 'pending')
                equal(ask('verify 1')['status'], 'verified')
                equal(ask(f"activate 1 {state['cut']}")['status'], 'active')
                verify_view(
                    ask('view'),
                    query=Q4_QUERY_INDEX,
                    generation=1,
                    plan='scan',
                    cut=state['cut'],
                    sequence=state['sequence'],
                    bag=initial_q4,
                )
                scan_build_ns = time.monotonic_ns() - scan_t0

                idx_t0 = time.monotonic_ns()
                equal(ask(f"build 2 1 {state['cut']}")['status'], 'pending')
                equal(ask('verify 2')['status'], 'verified')
                equal(ask(f"activate 2 {state['cut']}")['status'], 'active')
                verify_view(
                    ask('view'),
                    query=Q4_QUERY_INDEX,
                    generation=2,
                    plan='indexed',
                    cut=state['cut'],
                    sequence=state['sequence'],
                    bag=initial_q4,
                )
                indexed_replace_ns = time.monotonic_ns() - idx_t0

                snap_t0 = time.monotonic_ns()
                equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
                client.register(ask)
                registration_ns = time.monotonic_ns()
                renewal_ns = registration_ns
                client.unit(ask, state, snapshot=True)
                client.ack(ask)
                initial_snapshot_ns = time.monotonic_ns() - snap_t0

                sample_telemetry(ask, 'warmup', 0)
                measure('warmup_end', 0)

                previous_target_offset_s = None
                previous_offer_ns = None
                origin_ns = None

                for window in (1, 2, 3):
                    initial_inventory = run.bucket.inventory()
                    require(
                        any(k.startswith(f'ms146-v1/{run.bucket.name}/') for k in initial_inventory),
                        'expected ms146-v1 object-store namespace',
                    )
                    require(
                        not any(k.startswith(f'ms140-v2/{run.bucket.name}/') for k in initial_inventory),
                        'unexpected ms140-v2 keys in ms146-v1 fixture',
                    )
                    offset = len(run.bucket.mutation_events)
                    window_start_ns = time.monotonic_ns()
                    measure('work_start', window, segment=1 if window == 3 else None)
                    if origin_ns is None:
                        origin_ns = time.monotonic_ns()
                        record(
                            'ms146_warmup',
                            arm=arm,
                            pair=pair,
                            elapsed_ns=origin_ns - start_ns,
                            origin_ns=origin_ns,
                            cut=state['cut'],
                            seed_images=len(state['lineage']['images']),
                            init_ready_ns=init_ready_ns,
                            scan_build_ns=scan_build_ns,
                            indexed_replace_ns=indexed_replace_ns,
                            initial_snapshot_ns=initial_snapshot_ns,
                            initial_sales=ms145.serialize_bag(initial_sales),
                            initial_q4=ms145.serialize_bag(initial_q4),
                        )

                    for index, (label, sql_dml, keys, mutations) in enumerate(WINDOW_TRANSACTIONS[window]):
                        target_offset_s = WINDOW_OFFSETS[window][index]
                        target_ns = origin_ns + target_offset_s * 1_000_000_000
                        ms145._sleep_until(target_ns)
                        offered_ns = time.monotonic_ns()
                        miss_ns = ms145.validate_schedule_point(
                            origin_ns,
                            target_offset_s,
                            offered_ns,
                            previous_target_offset_s=previous_target_offset_s,
                            previous_offer_ns=previous_offer_ns,
                        )
                        previous_target_offset_s = target_offset_s
                        previous_offer_ns = offered_ns

                        require(
                            offered_ns - renewal_ns < 55_000_000_000
                            and offered_ns - registration_ns < 110_000_000_000,
                            'subscription lifetime margin exceeded',
                        )

                        prior = state
                        state = run.change(prior, sql_dml, keys)
                        captured_ns = time.monotonic_ns()
                        xid = state['lineage']['receipt'][1]
                        raw_ts = run.sql(
                            f"SELECT (extract(epoch from pg_xact_commit_timestamp('{xid}'::xid))*1000000000)::numeric(30,0)"
                        )
                        require(raw_ts.isdigit(), 'source commit timestamp unavailable')
                        commit_ns = int(raw_ts)

                        run.observe(ask, state)
                        sales_bag = sales(state)
                        q4_bag = snapshot(run.sql, Q4_QUERY_INDEX)
                        verify_view(
                            ask('view'),
                            query=Q4_QUERY_INDEX,
                            generation=2,
                            plan='indexed',
                            cut=state['cut'],
                            sequence=state['sequence'],
                            bag=q4_bag,
                        )
                        read_ns = time.monotonic_ns()
                        read_wall_ns = time.time_ns()

                        if label in ('D1', 'D2'):
                            ms145.verify_distinguishing_cut(
                                arm,
                                q4_bag,
                                sales_bag,
                                initial_q4,
                                initial_sales,
                                len(state['lineage']['images']),
                                label,
                            )

                        record(
                            'ms146_transaction',
                            arm=arm,
                            pair=pair,
                            window=window,
                            index=index,
                            label=label,
                            origin_ns=origin_ns,
                            target_offset_s=target_offset_s,
                            target_ns=target_ns,
                            offered_ns=offered_ns,
                            schedule_miss_ns=miss_ns,
                            mutations=mutations,
                            images=len(state['lineage']['images']),
                            cut=state['cut'],
                            sequence=state['sequence'],
                            source_capture_ns=captured_ns - offered_ns,
                            offer_to_verified_read_ns=read_ns - offered_ns,
                            source_commit_unix_ns=commit_ns,
                            verified_read_unix_ns=read_wall_ns,
                            commit_to_read_ns=read_wall_ns - commit_ns,
                            sales_bag=ms145.serialize_bag(sales_bag),
                            q4_bag=ms145.serialize_bag(q4_bag),
                        )

                        if window == 3 and index == 1:
                            sample_telemetry(ask, 'pre_kill', window, index)
                            measure('work_end', window, segment=1)
                            measure('recovery_start', window)
                            kill_t0 = time.monotonic_ns()
                            stack.close()
                            kill_drain_ns = time.monotonic_ns() - kill_t0

                            inspect_t0 = time.monotonic_ns()
                            with run.worker('inspect-stale') as child:
                                observed = json.loads(base.line(child.stdout))
                                equal(child.wait(timeout=20), 0)
                                equal(child.stdout.read(1), '')
                            inspect_stale_ns = time.monotonic_ns() - inspect_t0
                            require(inspect_stale_ns <= COLD_INSPECT_DEADLINE_NS, 'cold inspection deadline')
                            view_payload = observed.pop('view')
                            lifecycle = observed.pop('lifecycle')
                            proof.verify_inspection(observed, state, run.count)
                            equal(lifecycle['status'], 'active')
                            verify_view(
                                view_payload,
                                query=Q4_QUERY_INDEX,
                                generation=2,
                                plan='indexed',
                                cut=state['cut'],
                                sequence=state['sequence'],
                                bag=snapshot(run.sql, Q4_QUERY_INDEX),
                            )
                            run.drain()

                            drain_t0 = time.monotonic_ns()
                            proof.drain_process(
                                run,
                                expected_files=0,
                                expected_continuation='Low',
                                expected_ready_tail=896,
                                allow_prior_expiring=True,
                            )
                            offline_drain_ns = time.monotonic_ns() - drain_t0

                            age_t0 = time.monotonic_ns()
                            time.sleep(1.2)
                            age_wait_ns = time.monotonic_ns() - age_t0

                            resume_t0 = time.monotonic_ns()
                            ask, _ = stack.enter_context(run.process(fault='manual'))
                            equal(ask(), {'ready': state['cut']})
                            run.observe(ask, state)
                            verify_view(
                                ask('view'),
                                query=Q4_QUERY_INDEX,
                                generation=2,
                                plan='indexed',
                                cut=state['cut'],
                                sequence=state['sequence'],
                                bag=snapshot(run.sql, Q4_QUERY_INDEX),
                            )
                            resume_status, _ = sample_telemetry(ask, 'resume', window, index)
                            resume_ns = time.monotonic_ns() - resume_t0

                            client.unit(ask, state)
                            detected_ns = time.monotonic_ns()
                            detected_wall_ns = time.time_ns()
                            client.ack(ask)
                            recovery_completed_ns = time.monotonic_ns()
                            d1_deadline_ns = origin_ns + RECOVERY_DEADLINE_OFFSET_S * 1_000_000_000
                            require(
                                recovery_completed_ns < d1_deadline_ns,
                                'cold recovery and B delivery exceeded 33.0 s D1 deadline',
                            )
                            record(
                                'ms146_delivery',
                                arm=arm,
                                pair=pair,
                                window=window,
                                index=index,
                                label=label,
                                slot=0,
                                after_recovery=True,
                                offer_to_client_ns=detected_ns - offered_ns,
                                client_unix_ns=detected_wall_ns,
                                commit_to_client_ns=detected_wall_ns - commit_ns,
                            )
                            record(
                                'ms146_recovery',
                                arm=arm,
                                pair=pair,
                                window=window,
                                cut=state['cut'],
                                kill_drain_ns=kill_drain_ns,
                                inspect_stale_ns=inspect_stale_ns,
                                offline_drain_ns=offline_drain_ns,
                                age_wait_ns=age_wait_ns,
                                resume_ns=resume_ns,
                                inspect_plus_resume_ns=inspect_stale_ns + resume_ns,
                                total_ex_age_wait_ns=inspect_stale_ns + offline_drain_ns + resume_ns,
                                total_wall_ns=recovery_completed_ns - kill_t0,
                                activation_work=resume_status['activation_work'],
                                completed_before_d1=recovery_completed_ns < d1_deadline_ns,
                                d1_headroom_ns=d1_deadline_ns - recovery_completed_ns,
                                post_drain_wal_ids=POST_DRAIN_WAL_IDS,
                            )
                            sample_telemetry(ask, 'post_recovery_ack', window, index)
                            measure('recovery_end', window)
                            measure('idle_start', window)
                            ms145._sleep_until(d1_deadline_ns - BOUNDARY_PREP_NS)
                            measure('idle_end', window)
                            measure('work_start', window, segment=2)
                            continue

                        client.unit(ask, state)
                        detected_ns = time.monotonic_ns()
                        detected_wall_ns = time.time_ns()
                        client.ack(ask)
                        record(
                            'ms146_delivery',
                            arm=arm,
                            pair=pair,
                            window=window,
                            index=index,
                            label=label,
                            slot=0,
                            after_recovery=False,
                            offer_to_client_ns=detected_ns - offered_ns,
                            client_unix_ns=detected_wall_ns,
                            commit_to_client_ns=detected_wall_ns - commit_ns,
                        )
                        if window == 3 and index == 2:
                            record(
                                'ms146_first_cold_update',
                                arm=arm,
                                pair=pair,
                                window=window,
                                cut=state['cut'],
                                offer_to_verified_read_ns=read_ns - offered_ns,
                                commit_to_read_ns=read_wall_ns - commit_ns,
                                offer_to_client_ns=detected_ns - offered_ns,
                                commit_to_client_ns=detected_wall_ns - commit_ns,
                            )
                        sample_telemetry(ask, 'transaction', window, index)

                    if window == 2:
                        require(
                            time.monotonic_ns() - registration_ns < 110_000_000_000,
                            'subscription hard lifetime margin exceeded',
                        )
                        client.renew(ask)
                        renewal_ns = time.monotonic_ns()

                    measure('work_end', window, segment=2 if window == 3 else None)
                    measure('drain_start', window)
                    before_inv = run.bucket.inventory()
                    after_inv, debt = settle(run, ask, proof, window, (initial_inventory, offset, window, state))
                    sample_telemetry(ask, 'settled', window)

                    refs = ask('references')
                    highwaters = proof.check_id_highwater_sample(refs)
                    required = proof.reference_keys(run, refs) | active_metadata(run, refs)
                    inventory = run.bucket.inventory()
                    require(inventory == after_inv, 'settled inventory changed during verification')
                    require(required <= inventory.keys(), 'protected references missing after settlement')
                    require(
                        len(inventory) < 18 and sum(inventory.values()) < 13 * (1 << 20) // 4,
                        'settled inventory ceiling',
                    )
                    require(not run.bucket.mutation_truncated, 'mutation trace truncated')
                    pending = {
                        key
                        for event in run.bucket.mutation_events
                        if event['method'] in ('DELETE', 'MULTI_DELETE')
                        for key in event['keys']
                        if key in inventory
                    }
                    unreferenced = {key: size for key, size in inventory.items() if key not in required}
                    gc = refs['gc']
                    cutoff = proof.gc_cutoff_ms(gc, int(time.time() * 1000))
                    require(
                        cutoff is not None or not any('/compacted/' in k for k in unreferenced),
                        'cannot classify unused SSTs before first completed compaction',
                    )
                    eligible = {
                        key: size
                        for key, size in unreferenced.items()
                        if '/compacted/' in key
                        and cutoff is not None
                        and proof.ulid_timestamp_ms(Path(key).stem) < cutoff
                    }
                    debt_now = (len(unreferenced), sum(unreferenced.values()))
                    eligible_now = (len(eligible), sum(eligible.values()))
                    pending_now = (len(pending), sum(inventory[key] for key in pending))
                    record(
                        'ms140_economics_references',
                        window=window,
                        highwaters=highwaters,
                        replay_after_wal_id=refs['head']['replay_after_wal_id'],
                        verified_suffix_files=refs['inventory']['verified_suffix_files'],
                        protected=sorted(required),
                        inventory=inventory,
                        l0=refs['head']['l0'],
                        compacted=refs['head']['compacted'],
                        gc=gc,
                        delete_attempts_still_present=sorted(pending),
                        pending_delete_queue='unavailable',
                        unreferenced=unreferenced,
                        eligible_ssts=eligible,
                        cutoff_ms=cutoff,
                    )
                    require(
                        previous_unreferenced is None
                        or (debt_now[0] <= previous_unreferenced[0] and debt_now[1] <= previous_unreferenced[1]),
                        'unexplained settled debt growth',
                    )
                    require(
                        previous_eligible is None
                        or (eligible_now[0] <= previous_eligible[0] and eligible_now[1] <= previous_eligible[1]),
                        'eligible settled debt growth',
                    )
                    require(
                        previous_pending is None
                        or (pending_now[0] <= previous_pending[0] and pending_now[1] <= previous_pending[1]),
                        'pending deletion growth',
                    )
                    previous_unreferenced, previous_eligible, previous_pending = (
                        debt_now,
                        eligible_now,
                        pending_now,
                    )
                    if refs['head']['compacted'] and prior_l0 - inventory.keys():
                        merged = True
                    prior_l0.update(
                        f"ms146-v1/{run.bucket.name}/compacted/{v['sst']['id']}.sst"
                        for v in refs['head']['l0']
                    )
                    measure('drain_end', window)
                    record(
                        'ms140_economics_debt',
                        window=window,
                        objects=len(after_inv),
                        bytes=sum(after_inv.values()),
                        object_delta=None if previous_debt is None else len(after_inv) - previous_debt[0],
                        byte_delta=None if previous_debt is None else sum(after_inv.values()) - previous_debt[1],
                    )
                    previous_debt = (len(after_inv), sum(after_inv.values()))
                    record(
                        'ms146_window',
                        arm=arm,
                        pair=pair,
                        window=window,
                        elapsed_ns=time.monotonic_ns() - window_start_ns,
                        offered=4,
                        published=4,
                        inventory_before=before_inv,
                        inventory_after=after_inv,
                        settled=debt,
                    )

                    if window < 3:
                        next_window_target_ns = origin_ns + WINDOW_OFFSETS[window + 1][0] * 1_000_000_000
                        measure('idle_start', window)
                        ms145._sleep_until(next_window_target_ns - BOUNDARY_PREP_NS)
                        measure('idle_end', window)

                require(merged, 'no settled compaction with prior L0 disappearance')
                client.cancel(ask)
                sample_telemetry(ask, 'post_cancel', 3)
            measure('close', 3)
        finally:
            client.close()

    comparator = ms145.run_postgres_comparator(run.root, arm)
    record('ms146_postgres_comparator', pair=pair, **comparator)

    end_usage = resource.getrusage(resource.RUSAGE_SELF)
    record(
        'ms146_complete',
        arm=arm,
        pair=pair,
        elapsed_ns=time.monotonic_ns() - start_ns,
        supervisor_cpu_seconds=(
            end_usage.ru_utime + end_usage.ru_stime - usage.ru_utime - usage.ru_stime
        ),
        supervisor_peak_rss=end_usage.ru_maxrss,
        transactions=12,
        logical_mutations=42,
    )


def exercise_stage_b_boundary(run, proof):
    """Empirically verify the exact 33-row first binding limit on the live unmodified ms146-v1 binary."""
    run.ms140_sql = Q4_SQL
    run.ms140_target = 'sales'
    run.ms140_direct = False
    run.ms146 = True
    # Seed 28 extra customers (total 5 + 28 = 33 source rows > lifecycle::ROWS = 32).
    values = [
        f"({cid}, 'West-CH-Region-Unmatched-{cid:07d}')"
        for cid in range(9, 37)
    ]
    run.sql('BEGIN;\nINSERT INTO customers (customer_id, region) VALUES\n  ' + ',\n  '.join(values) + ';\nCOMMIT;')
    run.last_exit_guard = None
    t0 = time.monotonic_ns()
    with run.worker('init', fault='manual') as child:
        stdout_text = child.stdout.read()
        exit_code = child.wait(timeout=20)
    elapsed_ns = time.monotonic_ns() - t0
    inventory = run.bucket.inventory()
    wal_objects = {k: sz for k, sz in inventory.items() if '/wal/' in k}
    nonempty_wal_objects = {k: sz for k, sz in wal_objects.items() if sz > 0}
    compacted_objects = {k: sz for k, sz in inventory.items() if '/compacted/' in k}
    allowed_prefixes = (
        f'ms146-v1/{run.bucket.name}/manifest/',
        f'ms146-v1/{run.bucket.name}/compactions/',
        f'ms146-v1/{run.bucket.name}/wal/',
    )
    guard = getattr(run, 'last_exit_guard', None)
    proof.require(exit_code != 0, '33-row seed must fail closed under unmodified 32-row cap')
    proof.require(not stdout_text.strip(), 'failed 33-row init must not emit ready banner')
    proof.require(
        len(nonempty_wal_objects) == 0 and len(compacted_objects) == 0,
        f'33-row refusal committed data objects: wal={nonempty_wal_objects!r}, compacted={compacted_objects!r}',
    )
    proof.require(
        all(k.startswith(allowed_prefixes) for k in inventory),
        f'33-row refusal wrote unexpected keys: {sorted(inventory)!r}',
    )
    proof.require(
        guard in ('snapshot count', 'source capacity', 'delivery image capacity'),
        f'33-row refusal triggered unexpected guard: {guard!r}',
    )
    proof.record(
        'ms146_stage_b_boundary',
        attempted_seed_rows=33,
        exit_code=exit_code,
        refusal_guard=guard,
        elapsed_ns=elapsed_ns,
        bucket_objects_after_refusal=len(inventory),
        wal_fence_objects_after_refusal=len(wal_objects),
        nonempty_wal_objects_after_refusal=len(nonempty_wal_objects),
        wal_bytes_after_refusal=sum(wal_objects.values()),
        compacted_objects_after_refusal=len(compacted_objects),
        limits=stage_b_binding_limits(),
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--binary-sha256', required=True)
    parser.add_argument('--source-revision', required=True)
    parser.add_argument('--source-tree-sha256', required=True)
    parser.add_argument('--docker-daemon', default=DEFAULT_DAEMON)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--include-stage-b-boundary', action='store_true')
    args = parser.parse_args(argv)

    ms146_preflight()
    output_path = ms145.validate_output_path(args.output)
    campaign_deadline = time.monotonic() + CAMPAIGN_TIMEOUT_S
    if time.monotonic() + ADMISSION_MARGIN_S >= campaign_deadline:
        raise RuntimeError('campaign admission deadline')

    def on_interrupt(_signum, _frame):
        raise InterruptedError('campaign interrupted')

    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, on_interrupt)

    fd = os.open(output_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as stream, redirect_stdout(stream):
        ms145.check_exclusion(expected_daemon=args.docker_daemon)
        for arm, pair in SCHEDULE:
            case = f'{arm}-{pair}'
            if time.monotonic() + ADMISSION_MARGIN_S >= campaign_deadline:
                raise RuntimeError('campaign admission deadline')
            with fixture(
                args.source_revision,
                args.source_tree_sha256,
                args.binary,
                args.binary_sha256,
                5,
                'ms140',
                expected_daemon=args.docker_daemon,
            ) as resources:
                run, base, proof = resources
                signal.signal(signal.SIGALRM, base.timeout)
                proof.record(
                    'ms146_case',
                    case=case,
                    arm=arm,
                    pair=pair,
                    format='ms146-v1',
                    campaign='ms146',
                    deadline=campaign_deadline,
                )
                exercise_stage_a(run, base, proof, arm, pair)
                if (proof.source_pin(proof.ROOT) != (args.source_revision, args.source_tree_sha256)
                        or hashlib.sha256(args.binary.read_bytes()).hexdigest() != args.binary_sha256
                        or run.bucket.mutation_truncated
                        or time.monotonic() >= campaign_deadline):
                    raise RuntimeError('campaign identity, trace coverage or deadline changed')
            ms145.check_exclusion(expected_daemon=args.docker_daemon)
            proof.require(time.monotonic() < campaign_deadline, 'cleanup exceeded deadline')
            proof.record('ms146_case_complete', case=case, arm=arm, pair=pair, campaign='ms146')

        if args.include_stage_b_boundary:
            with fixture(
                args.source_revision,
                args.source_tree_sha256,
                args.binary,
                args.binary_sha256,
                5,
                'ms140',
                expected_daemon=args.docker_daemon,
            ) as resources:
                run, base, proof = resources
                signal.signal(signal.SIGALRM, base.timeout)
                exercise_stage_b_boundary(run, proof)
            ms145.check_exclusion(expected_daemon=args.docker_daemon)


if __name__ == '__main__':
    main()
