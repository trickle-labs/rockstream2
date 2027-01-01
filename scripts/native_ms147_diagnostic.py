"""Bounded MS-147 Stage 1/2/3 live diagnostic driver (docs/planning/ms147.md §9).

Preregistered progression:
  Stage 1 (32-row control): 31 seed -> 32 peak (5 active + 26 unmatched 32-byte customers)
  Stage 2a (progressive intermediate gate): 255 seed -> 256 peak (5 active + 250 unmatched)
  Stage 2b (target ~1,000 unrelated rows): 1,023 seed -> 1,024 peak (5 active + 1,018 unmatched)
    Counterbalanced 3-pair schedule vs Stage 1 control:
      control32-0 -> intermediate256-0 -> target1024-0 -> target1024-1
      -> control32-1 -> control32-2 -> target1024-2
  Stage 2c (exact 1,025-row refusal): 1,025 seed rows -> fail-closed before nonempty durable objects
  Stage 2d (lifecycle variation on 1,023 rows): Plan::Indexed Build 1 -> Activate,
    Build 2 -> 4 tails + 5th tail inline cancel (0 leaked b'B' keys), Build 3 -> Activate,
    Build 4 refused by ProfileVersionLedger, Drop, cold inspect + drain + reopen + rebuild + post-rebuild update
  Stage 2e (affected-key & output variation on ~1,000 rows): 1-key vs 16-key affected update at fixed
    995 rows (copied_images == 0, monotonic affected-key/probe/visit/clone scaling) + growing active matched
    orders from 3 -> 17 (16 sales groups, exact Target::Sales cap) -> 32 orders (exact 1,024 rows / 32 orders)
  Stage 2f (exact 33-order refusal): 990 customers + 33 orders = 1,023 rows (<= 1,024) -> isolates independent
    32-order cap fail-closed refusal before nonempty durable objects
  Stage 2g (exact 17-sales-group refusal): 992 customers + 18 orders in 17 regions = 1,010 rows (<= 1,024,
    <= 32 orders) -> isolates independent Target::Sales 16-group output cap refusal ("sales output capacity")
  Stage 3 (10,000-row static screen & refusal): static preflight refusal without live launch.
"""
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
import native_ms146_diagnostic as ms146

ROOT = Path(__file__).resolve().parents[1]

# Preregistered execution schedule: Stage 1 control-0 gates Stage 2a intermediate256-0,
# which gates Stage 2b target1024 counterbalanced pairs (control32 vs target1024).
SCHEDULE = (
    ('control32', 0),
    ('intermediate256', 0),
    ('target1024', 0),
    ('target1024', 1),
    ('control32', 1),
    ('control32', 2),
    ('target1024', 2),
)

ARM_EXTRA_CUSTOMERS = {
    'control32': 26,         # 5 + 26 = 31 seed -> 32 peak
    'intermediate256': 250,  # 5 + 250 = 255 seed -> 256 peak
    'target1024': 1_018,     # 5 + 1,018 = 1,023 seed -> 1,024 peak
}

UNMATCHED_START_ID = 9
BASE_ACTIVE_ROWS = ms145.SMALL_SEED_ROWS  # 5 (2 customers + 3 orders)
MS147_MAX_SOURCE_ROWS = 1_024
MS147_MAX_ORDERS = 32
MS147_SOURCE_BYTES_CAP = 64 << 10
MS147_ONLINE_VERSIONS = 8_192
MS147_RECOVERY_WORK_CAP = 2_000_000_000
MS147_AGGREGATE_WORK_CAP = 4_000_000_000
MS147_PER_KERNEL_WORK_CAP = 1_500_000_000
STAGE3_ROWS = 10_000

WINDOW_OFFSETS = ms145.WINDOW_OFFSETS
WINDOW_TRANSACTIONS = ms145.WINDOW_TRANSACTIONS
MAX_SCHEDULE_LATENESS_NS = ms145.MAX_SCHEDULE_LATENESS_NS
BOUNDARY_PREP_NS = ms145.BOUNDARY_PREP_NS
RECOVERY_DEADLINE_OFFSET_S = ms145.RECOVERY_DEADLINE_OFFSET_S
COLD_INSPECT_DEADLINE_NS = ms145.COLD_INSPECT_DEADLINE_NS
CAMPAIGN_TIMEOUT_S = 60 * 60
ADMISSION_MARGIN_S = ms145.ADMISSION_MARGIN_S
IMMUTABLE_GRANT_S = 60
IMMUTABLE_GRANT_MARGIN_S = 55
IMMUTABLE_GRANT_MARGIN_NS = IMMUTABLE_GRANT_MARGIN_S * 1_000_000_000
ACQUISITION_THROTTLE_S = 5
ACQUISITION_THROTTLE_NS = ACQUISITION_THROTTLE_S * 1_000_000_000
POST_DRAIN_WAL_IDS = ms145.POST_DRAIN_WAL_IDS
Q4_QUERY_INDEX = ms145.Q4_QUERY_INDEX
Q4_SQL = ms145.Q4_SQL
MS147_ACCESS_KEYS = ms146.MS146_ACCESS_KEYS
INSPECT_LINE_LIMIT = 256 << 10  # 256 KiB bound for 1,024-row inspect-stale JSON payload


def read_bounded_line(pipe, limit=INSPECT_LINE_LIMIT):
    """Read one newline-terminated JSON line up to `limit` bytes under a 20s SIGALRM."""
    signal.alarm(20)
    try:
        message = pipe.readline(limit)
    finally:
        signal.alarm(0)
    if not message.endswith('\n'):
        raise RuntimeError(f'missing or truncated response ({len(message)} bytes, limit={limit})')
    return message.rstrip('\n')


def seed_unmatched_customers_sql(count):
    """Return SQL seeding `count` unmatched customers with exact 32-byte UTF-8 regions."""
    if type(count) is not int or count < 0:
        raise ValueError(f'count must be a non-negative integer, got {count!r}')
    if count == 0:
        return ''
    values = []
    for offset in range(count):
        cid = UNMATCHED_START_ID + offset
        region = f'West-CH-Region-Unmatched-{cid:07d}'
        if len(region.encode('utf-8')) != 32:
            raise AssertionError(f'region {region!r} is not 32 UTF-8 bytes')
        values.append(f"({cid}, '{region}')")
    return 'BEGIN;\nINSERT INTO customers (customer_id, region) VALUES\n  ' + ',\n  '.join(values) + ';\nCOMMIT;'


def estimate_canonical_source_bytes(extra_customers, extra_orders=0):
    """Exact canonical key+JSON source bytes for the active fixture plus `extra_customers`."""
    # Active fixture rows: C(1,"North"), C(2,"South"), O(101,1,10), O(102,1,20), O(103,2,7)
    rows = [
        ('C', 1, 'North'),
        ('C', 2, 'South'),
        ('O', 101, 1, 1000),
        ('O', 102, 1, 2000),
        ('O', 103, 2, 700),
    ]
    for offset in range(extra_customers):
        cid = UNMATCHED_START_ID + offset
        rows.append(('C', cid, f'West-CH-Region-Unmatched-{cid:07d}'))
    for offset in range(extra_orders):
        rows.append(('O', 105 + offset, UNMATCHED_START_ID, 100))
    total = 0
    for row in rows:
        if row[0] == 'C':
            payload = json.dumps({'C': [row[1], row[2]]}, separators=(',', ':')).encode('utf-8')
        else:
            payload = json.dumps({'O': [row[1], row[2], row[3]]}, separators=(',', ':')).encode('utf-8')
        total += 9 + len(payload)
    return total


def stage3_static_refusal():
    """Return the exact Stage 3 10,000-row static preflight refusal without launching a live run."""
    rows = STAGE3_ROWS
    extra = rows - BASE_ACTIVE_ROWS
    canonical_bytes = estimate_canonical_source_bytes(extra)
    return {
        'stage': 'stage_3_static_refusal',
        'attempted_rows': rows,
        'live_execution_attempted': False,
        'admitted': False,
        'preserved_profiles': {'ms146_v1_max_rows': 32, 'ms147_v1_max_rows': MS147_MAX_SOURCE_ROWS},
        'estimated_canonical_source_bytes': canonical_bytes,
        'blocking_ceilings': [
            f'ONLINE_VERSIONS = {MS147_ONLINE_VERSIONS}: {rows} distinct live source versions alone exceed 8,192 before B snapshots, output, owner records, or tombstones',
            f'MS147_SOURCE_ROWS = {MS147_MAX_SOURCE_ROWS}: {rows} rows exceed the admitted 1,024-row profile cap',
            f'MS147_SOURCE_BYTES = {MS147_SOURCE_BYTES_CAP} B (64 KiB): representative 32-byte regions require {canonical_bytes} B > 65,536 B, exceeding 256-KiB DRAIN_WORK and 512-KiB ONLINE_WAL for B snapshots',
        ],
        'contract_requirement': 'Reopening 10,000 rows requires a separately authorized physical/recovery contract decision outside MS-147 (docs/planning/ms147.md §9 Stage 3).',
    }


def validate_immutable_grant_schedule(
    window_offsets=WINDOW_OFFSETS,
    recovery_deadline_offset_s=RECOVERY_DEADLINE_OFFSET_S,
):
    """Validate that the 3-window MS-147 schedule fits MS-148 immutable grants.

    Under MS-148, each writer grants at most 60 elapsed seconds (55 s margin)
    without renewal, per-slot acquisition is throttled to 5 s, and a cold
    restart starts with an empty grant table requiring explicit reacquisition.
    """
    if tuple(sorted(window_offsets)) != (1, 2, 3):
        raise ValueError(f'expected windows (1, 2, 3), got {sorted(window_offsets)!r}')
    all_offsets = []
    for window in (1, 2, 3):
        offsets = tuple(window_offsets[window])
        if not offsets:
            raise ValueError(f'window {window} has no offsets')
        for value in offsets:
            if type(value) is not int or value < 0:
                raise ValueError(f'invalid offset {value!r} in window {window}')
        all_offsets.extend(offsets)
    if any(b <= a for a, b in zip(all_offsets, all_offsets[1:])):
        raise ValueError(f'window offsets must be strictly increasing: {all_offsets!r}')
    if len(window_offsets[3]) < 3:
        raise ValueError('window 3 must include pre-restart, restart, and D1 offsets')

    pre_restart_end_s = window_offsets[3][1]
    reacquire_start_s = pre_restart_end_s
    final_offset_s = window_offsets[3][-1]
    post_restart_span_s = final_offset_s - reacquire_start_s

    if pre_restart_end_s >= IMMUTABLE_GRANT_MARGIN_S:
        raise ValueError(
            f'pre-restart span {pre_restart_end_s}s exceeds immutable grant margin '
            f'{IMMUTABLE_GRANT_MARGIN_S}s'
        )
    if reacquire_start_s < ACQUISITION_THROTTLE_S:
        raise ValueError(
            f'reacquisition offset {reacquire_start_s}s violates '
            f'{ACQUISITION_THROTTLE_S}s acquisition throttle'
        )
    if recovery_deadline_offset_s <= pre_restart_end_s:
        raise ValueError(
            f'recovery deadline {recovery_deadline_offset_s}s must exceed '
            f'restart offset {pre_restart_end_s}s'
        )
    if recovery_deadline_offset_s > window_offsets[3][2]:
        raise ValueError(
            f'recovery deadline {recovery_deadline_offset_s}s exceeds '
            f'D1 offset {window_offsets[3][2]}s'
        )
    if post_restart_span_s >= IMMUTABLE_GRANT_MARGIN_S:
        raise ValueError(
            f'post-restart span {post_restart_span_s}s exceeds immutable grant margin '
            f'{IMMUTABLE_GRANT_MARGIN_S}s'
        )
    return {
        'grant_lifetime_s': IMMUTABLE_GRANT_S,
        'grant_margin_s': IMMUTABLE_GRANT_MARGIN_S,
        'acquisition_throttle_s': ACQUISITION_THROTTLE_S,
        'pre_restart_span_s': pre_restart_end_s,
        'post_restart_span_s': post_restart_span_s,
        'recovery_deadline_offset_s': recovery_deadline_offset_s,
        'reacquisition_required_after_restart': True,
    }


def verify_renew_unsupported(ask, client, record=None, *, arm=None, pair=None, window=None):
    """Negative control: assert MS-148 refuses renew without mutating slot or request state."""
    prior_state = (client.generation, client.request, client.binding, client.token)
    response = client.mutate(ask, 'renew')
    if response != {'error': 'renew unsupported'}:
        raise AssertionError(
            f'expected MS-148 renew unsupported refusal, got {response!r}'
        )
    after_state = (client.generation, client.request, client.binding, client.token)
    if after_state != prior_state:
        raise AssertionError(
            f'refused renew mutated client state: {prior_state!r} -> {after_state!r}'
        )
    if record is not None:
        record(
            'ms147_renew_refused',
            arm=arm,
            pair=pair,
            window=window,
            generation=client.generation,
            request=client.request,
            error=response['error'],
        )
    return response


def reacquire_after_restart(
    ask,
    client,
    state,
    prior_registration_ns,
    record=None,
    *,
    arm=None,
    pair=None,
    window=None,
    directory_root=None,
    sleep_fn=time.sleep,
    now_ns_fn=time.monotonic_ns,
):
    """Reacquire an MS-148 immutable grant after cold restart and establish the snapshot cut."""
    old_generation = client.generation
    old_binding = client.binding
    old_token = client.token
    old_request = client.request

    expired = client.pull(ask, old_token)
    if type(expired) is not dict or expired.get('error') != 'RS_CURSOR_EXPIRED':
        raise AssertionError(
            f'expected RS_CURSOR_EXPIRED for old grant after restart, got {expired!r}'
        )

    elapsed_ns = now_ns_fn() - prior_registration_ns
    if elapsed_ns < ACQUISITION_THROTTLE_NS:
        wait_s = (ACQUISITION_THROTTLE_NS - elapsed_ns) / 1_000_000_000
        sleep_fn(wait_s)

    # Close the prior generation's SQLite client and isolate the new generation
    # in a fresh private 0o700 directory so AppClient never hits binding mismatch
    # or reuses stale staging state (docs/reference/native.md).
    if getattr(client, 'client', None) is not None:
        client.close()
    if directory_root is not None:
        next_dir = Path(directory_root) / f'client-gen-{old_generation + 1}'
        next_dir.mkdir(mode=0o700)
        os.chmod(next_dir, 0o700)
        client.directory = str(next_dir)

    client.register(ask)
    new_registration_ns = now_ns_fn()
    if client.generation != old_generation + 1:
        raise AssertionError(
            f'expected generation {old_generation + 1} after reacquisition, got {client.generation}'
        )
    if client.request != old_request + 1:
        raise AssertionError(
            f'expected request {old_request + 1} after reacquisition, got {client.request}'
        )
    if not client.binding or client.binding == old_binding:
        raise AssertionError('reacquisition reused previous binding')

    old_gen_reply = ask(
        f'app {client.principal} {client.credential} {old_generation} 0 pull {old_token}'
    )
    if old_gen_reply != {'error': 'invalid identity'}:
        raise AssertionError(
            f'expected invalid identity for old generation pull, got {old_gen_reply!r}'
        )
    old_token_reply = ask(
        f'app {client.principal} {client.credential} {client.generation} 0 pull {old_token}'
    )
    if old_token_reply != {'error': 'invalid frame'}:
        raise AssertionError(
            f'expected invalid frame for old token pull, got {old_token_reply!r}'
        )

    client.unit(ask, state, snapshot=True)
    client.ack(ask)
    if record is not None:
        record(
            'ms147_reacquired',
            arm=arm,
            pair=pair,
            window=window,
            cut=state['cut'],
            old_generation=old_generation,
            new_generation=client.generation,
            request=client.request,
            after_recovery=True,
        )
    return new_registration_ns


def ms147_preflight():
    """Validate frozen MS-147 preregistered Stage 1/2/3 constants before any live fixture starts."""
    grant_schedule = validate_immutable_grant_schedule()
    arms = {}
    for arm, extra in ARM_EXTRA_CUSTOMERS.items():
        seed_rows = BASE_ACTIVE_ROWS + extra
        peak_rows = seed_rows + 1  # +1 order on D1
        peak_bytes = estimate_canonical_source_bytes(extra, extra_orders=1)
        if peak_rows > MS147_MAX_SOURCE_ROWS:
            raise ValueError(f'{arm} peak rows {peak_rows} exceeds {MS147_MAX_SOURCE_ROWS}')
        if peak_bytes > MS147_SOURCE_BYTES_CAP:
            raise ValueError(f'{arm} peak canonical bytes {peak_bytes} exceeds {MS147_SOURCE_BYTES_CAP}')
        arms[arm] = {
            'extra_customers': extra,
            'seed_rows': seed_rows,
            'peak_rows': peak_rows,
            'peak_orders': 4,
            'peak_canonical_source_bytes': peak_bytes,
        }
    return {
        'format': 'ms147-v1',
        'max_source_rows': MS147_MAX_SOURCE_ROWS,
        'max_orders': MS147_MAX_ORDERS,
        'source_bytes_cap': MS147_SOURCE_BYTES_CAP,
        'online_versions_cap': MS147_ONLINE_VERSIONS,
        'recovery_work_cap': MS147_RECOVERY_WORK_CAP,
        'aggregate_work_cap': MS147_AGGREGATE_WORK_CAP,
        'per_kernel_work_cap': MS147_PER_KERNEL_WORK_CAP,
        'post_drain_wal_ids': POST_DRAIN_WAL_IDS,
        'schedule': [f'{arm}-{pair}' for arm, pair in SCHEDULE],
        'immutable_grant_schedule': grant_schedule,
        'arms': arms,
        'stage3_static_refusal': stage3_static_refusal(),
    }


def verify_ms147_distinguishing_cut(arm, q4_bag, sales_bag, initial_q4, initial_sales, image_count, label):
    """Assert exact D1 divergence and D2 convergence for any arm containing customer 9."""
    seed_rows = BASE_ACTIVE_ROWS + ARM_EXTRA_CUSTOMERS[arm]
    if label == 'D1':
        if image_count != seed_rows + 1:
            raise AssertionError(f'{arm} D1 expected {seed_rows + 1} images, got {image_count}')
        if q4_bag.get((ms145.DISTINGUISHING_REGION,), 0) != 1:
            raise AssertionError(f'{arm} D1 missing distinguishing region in Q4 EXISTS')
        if sales_bag.get(ms145.DISTINGUISHING_SALES_ROW, 0) != 1:
            raise AssertionError(f'{arm} D1 missing distinguishing row in sales')
        expected_q4 = dict(initial_q4)
        expected_q4[(ms145.DISTINGUISHING_REGION,)] = expected_q4.get((ms145.DISTINGUISHING_REGION,), 0) + 1
        expected_sales = dict(initial_sales)
        expected_sales[ms145.DISTINGUISHING_SALES_ROW] = expected_sales.get(ms145.DISTINGUISHING_SALES_ROW, 0) + 1
        if dict(q4_bag) != expected_q4 or dict(sales_bag) != expected_sales:
            raise AssertionError(f'{arm} D1 unexpected bag delta')
    elif label == 'D2':
        if image_count != seed_rows:
            raise AssertionError(f'{arm} D2 expected {seed_rows} images, got {image_count}')
        if dict(q4_bag) != dict(initial_q4) or dict(sales_bag) != dict(initial_sales):
            raise AssertionError(f'{arm} D2 did not return to initial bags')
    else:
        raise ValueError(f'unexpected distinguishing label {label!r}')


def run_postgres_comparator(pg_socket, arm):
    """Run the matched 12-cut, 6-query persistent-connection PostgreSQL 18.7 comparator for MS-147."""
    extra = ARM_EXTRA_CUSTOMERS[arm]
    seed_sql = seed_unmatched_customers_sql(extra)
    lines = [
        'DROP TABLE IF EXISTS orders, customers CASCADE;',
        'CREATE TABLE customers (customer_id BIGINT PRIMARY KEY, region TEXT NOT NULL);',
        'CREATE TABLE orders (order_id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, amount NUMERIC(18,2) NOT NULL);',
        "INSERT INTO customers VALUES (1, 'North'), (2, 'South');",
        'INSERT INTO orders VALUES (101, 1, 10.00), (102, 1, 20.00), (103, 2, 7.00);',
    ]
    if seed_sql:
        lines.append(seed_sql)
    queries = (
        ('sales', "SELECT region, count(*)::bigint, (sum(amount)*100)::bigint FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY region ORDER BY region"),
        ('orders', "SELECT order_id, (amount*100)::bigint FROM orders ORDER BY order_id"),
        ('r2', "SELECT region, count(*)::bigint FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY region ORDER BY region"),
        ('r3', "SELECT region, (sum(amount)*100)::bigint FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY region ORDER BY region"),
        ('r4', "SELECT region, count(*)::bigint FROM customers c JOIN orders o ON c.customer_id=o.customer_id WHERE o.amount > 0 GROUP BY region ORDER BY region"),
        ('q4', "SELECT DISTINCT c.region FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id) ORDER BY c.region"),
    )
    cut = 0
    for window in (1, 2, 3):
        for label, dml, _, _ in WINDOW_TRANSACTIONS[window]:
            cut += 1
            lines.append(f'BEGIN; {dml} COMMIT;')
            lines.append(f"SELECT 'CUT_START', {cut}, '{label}', (extract(epoch from clock_timestamp())*1000000000)::numeric(30,0);")
            for name, qsql in queries:
                lines.append(f"SELECT 'Q', '{name}', count(*) FROM ({qsql}) t;")
            lines.append(f"SELECT 'CUT_END', {cut}, (extract(epoch from clock_timestamp())*1000000000)::numeric(30,0);")
    script = '\n'.join(lines) + '\n'
    env = {'PATH': os.environ['PATH'], 'LC_ALL': 'C', 'TZ': 'UTC'}
    t0 = time.monotonic_ns()
    result = subprocess.run(
        [
            'psql', '-XqAtw', '-v', 'ON_ERROR_STOP=1',
            '-h', str(pg_socket), '-p', '5432', '-U', 'postgres', '-d', 'postgres',
        ],
        input=script,
        text=True,
        env=env,
        timeout=30,
        check=True,
        stdout=subprocess.PIPE,
    )
    elapsed_ns = time.monotonic_ns() - t0
    starts, ends = {}, {}
    for line in result.stdout.splitlines():
        parts = line.split('|')
        if parts[0] == 'CUT_START':
            starts[int(parts[1])] = int(parts[3])
        elif parts[0] == 'CUT_END':
            ends[int(parts[1])] = int(parts[2])
    if len(starts) != 12 or len(ends) != 12:
        raise RuntimeError(f'incomplete postgres comparator output: {len(starts)}/{len(ends)}')
    cut_ns = [ends[i] - starts[i] for i in range(1, 13)]
    return {
        'arm': arm,
        'extra_customers': extra,
        'cuts': 12,
        'total_elapsed_ns': elapsed_ns,
        'cut_elapsed_ns': cut_ns,
    }


def exercise_fixture(run, base, proof, arm, pair, fail_startup_list=False):
    """Execute one fresh MS-147 Stage 1/2a/2b fixture with ROCKSTREAM_NATIVE_MS147=1."""
    if arm not in ARM_EXTRA_CUSTOMERS or type(pair) is not int or pair not in (0, 1, 2):
        raise ValueError(f'invalid MS-147 arm/pair: {(arm, pair)!r}')
    equal, require, record = base.equal, proof.require, proof.record
    preflight = ms147_preflight()
    run.ms140_sql = Q4_SQL
    run.ms140_target = 'sales'
    run.ms140_direct = False
    run.ms146 = False
    run.ms147 = True

    extra_customers = ARM_EXTRA_CUSTOMERS[arm]
    seed_sql = seed_unmatched_customers_sql(extra_customers)
    if seed_sql:
        run.sql(seed_sql)

    commit_timestamps = run.sql('SHOW track_commit_timestamp') == 'on'
    require(commit_timestamps, 'track_commit_timestamp must be on')
    start_ns = time.monotonic_ns()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    record(
        'ms147_start',
        arm=arm,
        pair=pair,
        format='ms147-v1',
        query=Q4_QUERY_INDEX,
        extra_customers=extra_customers,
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
        record('ms147_measure', **payload)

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
                for key in MS147_ACCESS_KEYS
            ),
            'ms147 byte counters unavailable',
        )
        status_access = status.get('access') if type(status) is dict else None
        require(
            type(status) is dict
            and type(status.get('activation_work')) is int
            and status['activation_work'] >= 0,
            'activation_work unavailable',
        )
        record(
            'ms147_telemetry',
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
            **{key: stats_access[key] for key in MS147_ACCESS_KEYS},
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

    with tempfile.TemporaryDirectory(prefix='ms147-app-') as app_tmp:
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

                expected_seed_rows = BASE_ACTIVE_ROWS + extra_customers
                require(
                    len(state['lineage']['images']) == expected_seed_rows,
                    f'expected {expected_seed_rows} seed images, got {len(state["lineage"]["images"])}',
                )
                initial_sales = sales(state)
                initial_q4 = snapshot(run.sql, Q4_QUERY_INDEX)

                # On ms147-v1/, both initial Build 1 and replacement Build 2 MUST select Plan::Indexed.
                build1_t0 = time.monotonic_ns()
                equal(ask(f"build 1 0 {state['cut']}")['status'], 'pending')
                equal(ask('verify 1')['status'], 'verified')
                equal(ask(f"activate 1 {state['cut']}")['status'], 'active')
                verify_view(
                    ask('view'),
                    query=Q4_QUERY_INDEX,
                    generation=1,
                    plan='indexed',
                    cut=state['cut'],
                    sequence=state['sequence'],
                    bag=initial_q4,
                )
                build1_ns = time.monotonic_ns() - build1_t0

                build2_t0 = time.monotonic_ns()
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
                build2_ns = time.monotonic_ns() - build2_t0

                snap_t0 = time.monotonic_ns()
                equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
                client.register(ask)
                registration_ns = time.monotonic_ns()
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
                        any(k.startswith(f'ms147-v1/{run.bucket.name}/') for k in initial_inventory),
                        'expected ms147-v1 object-store namespace',
                    )
                    require(
                        not any(
                            k.startswith((f'ms146-v1/{run.bucket.name}/', f'ms140-v2/{run.bucket.name}/'))
                            for k in initial_inventory
                        ),
                        'unexpected foreign namespace keys in ms147-v1 fixture',
                    )
                    offset = len(run.bucket.mutation_events)
                    window_start_ns = time.monotonic_ns()
                    measure('work_start', window, segment=1 if window == 3 else None)
                    if origin_ns is None:
                        origin_ns = time.monotonic_ns()
                        record(
                            'ms147_warmup',
                            arm=arm,
                            pair=pair,
                            elapsed_ns=origin_ns - start_ns,
                            origin_ns=origin_ns,
                            cut=state['cut'],
                            seed_images=len(state['lineage']['images']),
                            init_ready_ns=init_ready_ns,
                            indexed_build1_ns=build1_ns,
                            indexed_replace_ns=build2_ns,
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
                            offered_ns - registration_ns < IMMUTABLE_GRANT_MARGIN_NS,
                            'immutable subscription grant margin exceeded',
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
                            verify_ms147_distinguishing_cut(
                                arm,
                                q4_bag,
                                sales_bag,
                                initial_q4,
                                initial_sales,
                                len(state['lineage']['images']),
                                label,
                            )

                        record(
                            'ms147_transaction',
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
                                observed = json.loads(read_bounded_line(child.stdout))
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
                            if fail_startup_list:
                                feedback_before = base.confirmed(run.sql)
                                equal(feedback_before, state['cut'])
                                with run.process(
                                    fault='list503-startup-collect',
                                    error='storage reserve exhausted',
                                    list_failure=True,
                                ):
                                    pass
                                failure = run.bucket.stats()
                                require(
                                    len(failure['fault_events']) == 1
                                    and failure['fault_events'][0]['fault'] == 'list503'
                                    and 'list-type=2' in failure['fault_events'][0]['path'],
                                    'startup collector LIST fault was not delivered exactly once',
                                )
                                fault_event = failure['fault_events'][0]
                                require(
                                    'manifest' in fault_event['path']
                                    and failure['requests'] == fault_event['request']
                                    and failure['operations']['LIST']['statuses'].get('503') == 1,
                                    'LIST refusal did not stop before later Silo mutations',
                                )
                                mutation_order = [
                                    {
                                        'request': event['request'],
                                        'method': event['method'],
                                        'status': event['status'],
                                        'keys': event['keys'],
                                        'outcome': event['outcome'],
                                    }
                                    for event in run.bucket.mutation_events
                                ]
                                require(
                                    not any(event['request'] > fault_event['request']
                                            for event in run.bucket.mutation_events),
                                    'collector dispatched a mutation after LIST refusal',
                                )
                                feedback_after = base.confirmed(run.sql)
                                equal(feedback_after, feedback_before)
                                record(
                                    'ms147_startup_list_failure',
                                    arm=arm,
                                    pair=pair,
                                    site=run.list_failure_site,
                                    fault_event=fault_event,
                                    operations=failure['operations'],
                                    mutation_order=mutation_order,
                                    feedback_before=feedback_before,
                                    feedback_after=feedback_after,
                                )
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

                            # Under MS-148, a restarted writer starts with an empty grant table:
                            # reject the old grant, reacquire a fresh binding at the recovered cut,
                            # and establish the snapshot atomically before the D1 deadline.
                            registration_ns = reacquire_after_restart(
                                ask,
                                client,
                                state,
                                registration_ns,
                                record,
                                arm=arm,
                                pair=pair,
                                window=window,
                                directory_root=app_tmp,
                            )
                            detected_ns = time.monotonic_ns()
                            detected_wall_ns = time.time_ns()
                            recovery_completed_ns = time.monotonic_ns()
                            d1_deadline_ns = origin_ns + RECOVERY_DEADLINE_OFFSET_S * 1_000_000_000
                            require(
                                recovery_completed_ns < d1_deadline_ns,
                                'cold recovery and post-restart snapshot reacquisition exceeded 33.0 s D1 deadline',
                            )
                            record(
                                'ms147_delivery',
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
                                'ms147_recovery',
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
                            'ms147_delivery',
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
                                'ms147_first_cold_update',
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
                            time.monotonic_ns() - registration_ns < IMMUTABLE_GRANT_MARGIN_NS,
                            'immutable subscription grant margin exceeded',
                        )
                        verify_renew_unsupported(
                            ask,
                            client,
                            record,
                            arm=arm,
                            pair=pair,
                            window=window,
                        )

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
                        f"ms147-v1/{run.bucket.name}/compacted/{v['sst']['id']}.sst"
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
                        'ms147_window',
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

    comparator = run_postgres_comparator(run.root, arm)
    record('ms147_postgres_comparator', pair=pair, **comparator)

    end_usage = resource.getrusage(resource.RUSAGE_SELF)
    record(
        'ms147_complete',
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


def exercise_boundary_1025(run, proof):
    """Empirically verify the exact 1,025-row one-over refusal on live ms147-v1."""
    run.ms140_sql = Q4_SQL
    run.ms140_target = 'sales'
    run.ms140_direct = False
    run.ms146 = False
    run.ms147 = True
    # 5 active + 1,020 unmatched = 1,025 source rows > MS147_SOURCE_ROWS (1,024).
    run.sql(seed_unmatched_customers_sql(1_020))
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
        f'ms147-v1/{run.bucket.name}/manifest/',
        f'ms147-v1/{run.bucket.name}/compactions/',
        f'ms147-v1/{run.bucket.name}/wal/',
    )
    guard = getattr(run, 'last_exit_guard', None)
    proof.require(exit_code != 0, '1,025-row seed must fail closed under 1,024-row MS-147 cap')
    proof.require(not stdout_text.strip(), 'failed 1,025-row init must not emit ready banner')
    proof.require(
        len(nonempty_wal_objects) == 0 and len(compacted_objects) == 0,
        f'1,025-row refusal committed data objects: wal={nonempty_wal_objects!r}, compacted={compacted_objects!r}',
    )
    proof.require(
        all(k.startswith(allowed_prefixes) for k in inventory),
        f'1,025-row refusal wrote unexpected keys: {sorted(inventory)!r}',
    )
    proof.require(
        guard in ('snapshot count', 'source capacity', 'MS-147 seed row capacity'),
        f'1,025-row refusal triggered unexpected guard: {guard!r}',
    )
    proof.record(
        'ms147_boundary_1025',
        attempted_seed_rows=1_025,
        exit_code=exit_code,
        refusal_guard=guard,
        elapsed_ns=elapsed_ns,
        bucket_objects_after_refusal=len(inventory),
        wal_fence_objects_after_refusal=len(wal_objects),
        nonempty_wal_objects_after_refusal=len(nonempty_wal_objects),
        wal_bytes_after_refusal=sum(wal_objects.values()),
        compacted_objects_after_refusal=len(compacted_objects),
    )


def exercise_lifecycle_variation(run, base, proof):
    """Exercise 1,023-row MS-147 inline cancel on 5th tail, 3rd-build ledger refusal, Drop, and cold reopen."""
    equal, require, record = base.equal, proof.require, proof.record
    run.ms140_sql = Q4_SQL
    run.ms140_target = 'sales'
    run.ms140_direct = False
    run.ms146 = False
    run.ms147 = True
    run.sql(seed_unmatched_customers_sql(1_018))
    t0 = time.monotonic_ns()
    with ExitStack() as stack:
        ask, _ = stack.enter_context(run.process('init', fault='manual', kill=True))
        ready = ask()
        state = run.snapshot()
        equal(ready, {'ready': state['cut']})
        run.observe(ask, state)
        require(len(state['lineage']['images']) == 1_023, 'expected 1,023 seed images')

        # Cycle 1: Build 1 -> Verify -> Activate (Plan::Indexed).
        equal(ask(f"build 1 0 {state['cut']}")['status'], 'pending')
        equal(ask('verify 1')['status'], 'verified')
        equal(ask(f"activate 1 {state['cut']}")['status'], 'active')
        verify_view(
            ask('view'),
            query=Q4_QUERY_INDEX,
            generation=1,
            plan='indexed',
            cut=state['cut'],
            sequence=state['sequence'],
            bag=snapshot(run.sql, Q4_QUERY_INDEX),
        )

        # Cycle 2: Build 2 (pending) -> 4 tails remain pending -> 5th tail triggers inline cancel.
        equal(ask(f"build 2 1 {state['cut']}")['status'], 'pending')
        for step in range(5):
            dml, keys = (ms145.TX_A, ms145.KEYS_AB) if step % 2 == 0 else (ms145.TX_B, ms145.KEYS_AB)
            state = run.change(state, dml, keys)
            run.observe(ask, state)
            st = ask('status')
            if step < 4:
                equal(st['status'], 'pending')
            else:
                equal(st['status'], 'cancelled')
                equal(st['reason'], 'capacity')

        # Cycle 3: Build 3 -> Verify -> Activate (consumes ~7,223 of 8,192 ledger versions,
        # leaving ~969 < 2,692 required for another 1,023-row build cycle).
        equal(ask(f"build 3 1 {state['cut']}")['status'], 'pending')
        equal(ask('verify 3')['status'], 'verified')
        equal(ask(f"activate 3 {state['cut']}")['status'], 'active')
        verify_view(
            ask('view'),
            query=Q4_QUERY_INDEX,
            generation=3,
            plan='indexed',
            cut=state['cut'],
            sequence=state['sequence'],
            bag=snapshot(run.sql, Q4_QUERY_INDEX),
        )

        # Cycle 4 on the same uninterrupted writer MUST be refused by ProfileVersionLedger (> 8,192).
        fourth_reply = ask(f"build 4 3 {state['cut']}")
        equal(fourth_reply, {'status': 'rejected'})

        # Drop active generation 3 -> cold kill + inspect-stale + offline drain + cold resume -> rebuild admitted!
        equal(ask(f"drop 4 3 {state['cut']}")['status'], 'dropped')
        equal(ask('view'), {'error': 'absent'})
        stack.close()

        with run.worker('inspect-stale') as child:
            observed = json.loads(read_bounded_line(child.stdout))
            equal(child.wait(timeout=20), 0)
            equal(child.stdout.read(1), '')
        view_payload = observed.pop('view')
        lifecycle = observed.pop('lifecycle')
        proof.verify_inspection(observed, state, run.count)
        equal(lifecycle['status'], 'dropped')
        equal(view_payload, {'error': 'absent'})
        run.drain()
        proof.drain_process(
            run,
            expected_files=0,
            expected_continuation='Low',
            expected_ready_tail=896,
            allow_prior_expiring=True,
        )
        time.sleep(1.2)

        ask, _ = stack.enter_context(run.process(fault='manual'))
        equal(ask(), {'ready': state['cut']})
        run.observe(ask, state)
        # Fresh cold worker reinitializes ProfileVersionLedger from actual verified surviving versions.
        equal(ask(f"build 5 0 {state['cut']}")['status'], 'pending')
        equal(ask('verify 5')['status'], 'verified')
        equal(ask(f"activate 5 {state['cut']}")['status'], 'active')
        verify_view(
            ask('view'),
            query=Q4_QUERY_INDEX,
            generation=5,
            plan='indexed',
            cut=state['cut'],
            sequence=state['sequence'],
            bag=snapshot(run.sql, Q4_QUERY_INDEX),
        )
        # Apply one post-rebuild CDC transaction to prove rebuilt Plan::Indexed advances incrementally.
        state = run.change(state, ms145.TX_B, ms145.KEYS_AB)
        run.observe(ask, state)
        verify_view(
            ask('view'),
            query=Q4_QUERY_INDEX,
            generation=5,
            plan='indexed',
            cut=state['cut'],
            sequence=state['sequence'],
            bag=snapshot(run.sql, Q4_QUERY_INDEX),
        )
        post_resume_status = ask('status')
        record(
            'ms147_lifecycle_variation',
            seed_images=1_023,
            inline_cancel_verified=True,
            build4_refused_before_reopen=True,
            rebuilt_after_cold_reopen=True,
            rebuilt_plan='indexed',
            rebuilt_generation=5,
            post_rebuild_update_verified=True,
            activation_work=post_resume_status['activation_work'],
            elapsed_ns=time.monotonic_ns() - t0,
        )


def exercise_affected_key_and_output_variation(run, base, proof):
    """Exercise Stage 2e: separate affected-key (1 vs 16 keys) and output (3 -> 18 -> 32 orders) variations."""
    equal, require, record = base.equal, proof.require, proof.record
    run.ms140_sql = Q4_SQL
    run.ms140_target = 'sales'
    run.ms140_direct = False
    run.ms146 = False
    run.ms147 = True
    # 5 active + 990 unmatched customers = 995 seed rows (992 customers + 3 orders),
    # leaving exact headroom for +29 orders -> 1,024 total rows and 32 orders.
    run.sql(seed_unmatched_customers_sql(990))
    t0 = time.monotonic_ns()
    with ExitStack() as stack:
        ask, _ = stack.enter_context(run.process('init', fault='manual', kill=True))
        ready = ask()
        state = run.snapshot()
        equal(ready, {'ready': state['cut']})
        run.observe(ask, state)
        require(len(state['lineage']['images']) == 995, 'expected 995 seed images')

        equal(ask(f"build 1 0 {state['cut']}")['status'], 'pending')
        equal(ask('verify 1')['status'], 'verified')
        equal(ask(f"activate 1 {state['cut']}")['status'], 'active')
        verify_view(
            ask('view'),
            query=Q4_QUERY_INDEX,
            generation=1,
            plan='indexed',
            cut=state['cut'],
            sequence=state['sequence'],
            bag=snapshot(run.sql, Q4_QUERY_INDEX),
        )

        def snap_bytes():
            st = ask('stats')['access']
            return st['head_serialized_bytes'], st['data_put_bytes']

        # Affected-key variation 1: single affected customer (cid=1).
        h0, p0 = snap_bytes()
        state = run.change(state, "UPDATE customers SET region='NorthEast' WHERE customer_id=1;", [('C', 1)])
        run.observe(ask, state)
        verify_view(
            ask('view'), query=Q4_QUERY_INDEX, generation=1, plan='indexed',
            cut=state['cut'], sequence=state['sequence'], bag=snapshot(run.sql, Q4_QUERY_INDEX),
        )
        sa1 = ask('status')['access']
        h1, p1 = snap_bytes()
        require(sa1['copied_images'] == 0, f'1-key variation copied_images={sa1["copied_images"]}')

        # Affected-key variation 2: 16 affected customers (cid 1, 2, 9..22) in one atomic transaction.
        affected_cids = [1, 2, *range(9, 23)]
        dml_16 = '\n'.join(
            f"UPDATE customers SET region='Updated-Region-Key-{cid:07d}' WHERE customer_id={cid};"
            for cid in affected_cids
        )
        state = run.change(state, dml_16, [('C', cid) for cid in affected_cids])
        run.observe(ask, state)
        verify_view(
            ask('view'), query=Q4_QUERY_INDEX, generation=1, plan='indexed',
            cut=state['cut'], sequence=state['sequence'], bag=snapshot(run.sql, Q4_QUERY_INDEX),
        )
        sa16 = ask('status')['access']
        h2, p2 = snap_bytes()
        require(sa16['copied_images'] == 0, f'16-key variation copied_images={sa16["copied_images"]}')
        require(
            sa16['affected_keys'] > sa1['affected_keys']
            and sa16['probes'] > sa1['probes']
            and sa16['visits'] > sa1['visits']
            and sa16['staged_row_clones'] > sa1['staged_row_clones'],
            f'affected-key counters did not scale with affected keys: 1-key={sa1!r}, 16-key={sa16!r}',
        )

        # Output variation: grow active orders from 3 (2 regions) -> 17 (16 regions, exact Target::Sales cap)
        # -> 32 (16 regions, exact MS147_MAX_ORDERS & MS147_MAX_SOURCE_ROWS = 1,024).
        dml_out1 = '\n'.join(
            f"INSERT INTO orders (order_id, customer_id, amount) VALUES ({201 + i}, {30 + i}, 1.00);"
            for i in range(14)
        )
        state = run.change(state, dml_out1, [('O', 201 + i) for i in range(14)])
        run.observe(ask, state)
        q4_17 = snapshot(run.sql, Q4_QUERY_INDEX)
        verify_view(
            ask('view'), query=Q4_QUERY_INDEX, generation=1, plan='indexed',
            cut=state['cut'], sequence=state['sequence'], bag=q4_17,
        )
        h3, p3 = snap_bytes()
        require(len(q4_17) == 16 and len(state['lineage']['images']) == 1_009, 'unexpected 17-order/16-region state')

        reuse_cids = [1, *range(30, 44)]
        dml_out2 = '\n'.join(
            f"INSERT INTO orders (order_id, customer_id, amount) VALUES ({215 + i}, {cid}, 1.00);"
            for i, cid in enumerate(reuse_cids)
        )
        state = run.change(state, dml_out2, [('O', 215 + i) for i in range(15)])
        run.observe(ask, state)
        q4_32 = snapshot(run.sql, Q4_QUERY_INDEX)
        verify_view(
            ask('view'), query=Q4_QUERY_INDEX, generation=1, plan='indexed',
            cut=state['cut'], sequence=state['sequence'], bag=q4_32,
        )
        h4, p4 = snap_bytes()
        require(len(q4_32) == 16 and len(state['lineage']['images']) == 1_024, 'unexpected 32-order/1024-row state')
        require((h4 - h3) > (h1 - h0), f'expected 16-region/32-order head ({h4 - h3}) > 2-region/3-order head ({h1 - h0})')

        record(
            'ms147_variations',
            seed_images=995,
            peak_images=1_024,
            peak_orders=32,
            affected_key_variation={
                'one_key': {
                    'affected_keys': sa1['affected_keys'],
                    'probes': sa1['probes'],
                    'visits': sa1['visits'],
                    'copied_images': sa1['copied_images'],
                    'staged_row_clones': sa1['staged_row_clones'],
                    'head_bytes_delta': h1 - h0,
                    'data_put_bytes_delta': p1 - p0,
                },
                'sixteen_keys': {
                    'affected_keys': sa16['affected_keys'],
                    'probes': sa16['probes'],
                    'visits': sa16['visits'],
                    'copied_images': sa16['copied_images'],
                    'staged_row_clones': sa16['staged_row_clones'],
                    'head_bytes_delta': h2 - h1,
                    'data_put_bytes_delta': p2 - p1,
                },
            },
            output_variation={
                'orders_3_regions_2_head_bytes': h1 - h0,
                'orders_17_regions_16_head_bytes': h3 - h2,
                'orders_17_regions_16_put_bytes': p3 - p2,
                'orders_32_regions_16_head_bytes': h4 - h3,
                'orders_32_regions_16_put_bytes': p4 - p3,
                'final_output_regions': len(q4_32),
            },
            elapsed_ns=time.monotonic_ns() - t0,
        )


def exercise_boundary_33_orders(run, proof):
    """Empirically verify exact 33rd-order refusal independently of the 1,024-row cap (990 C + 33 O = 1,023 rows)."""
    run.ms140_sql = Q4_SQL
    run.ms140_target = 'sales'
    run.ms140_direct = False
    run.ms146 = False
    run.ms147 = True
    # 2 + 988 = 990 customers; 3 + 30 = 33 orders; total = 1,023 rows <= 1,024!
    run.sql(seed_unmatched_customers_sql(988))
    order_vals = ',\n  '.join(f'({201 + i}, {9 + i}, 1.00)' for i in range(30))
    run.sql(f'BEGIN;\nINSERT INTO orders (order_id, customer_id, amount) VALUES\n  {order_vals};\nCOMMIT;')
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
        f'ms147-v1/{run.bucket.name}/manifest/',
        f'ms147-v1/{run.bucket.name}/compactions/',
        f'ms147-v1/{run.bucket.name}/wal/',
    )
    guard = getattr(run, 'last_exit_guard', None)
    proof.require(exit_code != 0, '33-order seed must fail closed under 32-order MS-147 cap')
    proof.require(not stdout_text.strip(), 'failed 33-order init must not emit ready banner')
    proof.require(
        len(nonempty_wal_objects) == 0 and len(compacted_objects) == 0,
        f'33-order refusal committed data objects: wal={nonempty_wal_objects!r}, compacted={compacted_objects!r}',
    )
    proof.require(
        all(k.startswith(allowed_prefixes) for k in inventory),
        f'33-order refusal wrote unexpected keys: {sorted(inventory)!r}',
    )
    proof.require(
        guard in ('postgres row count', 'snapshot order count', 'MS-147 order capacity'),
        f'33-order refusal triggered unexpected guard: {guard!r}',
    )
    proof.record(
        'ms147_boundary_33_orders',
        attempted_seed_rows=1_023,
        attempted_seed_orders=33,
        exit_code=exit_code,
        refusal_guard=guard,
        elapsed_ns=elapsed_ns,
        bucket_objects_after_refusal=len(inventory),
        wal_fence_objects_after_refusal=len(wal_objects),
        nonempty_wal_objects_after_refusal=len(nonempty_wal_objects),
        wal_bytes_after_refusal=sum(wal_objects.values()),
        compacted_objects_after_refusal=len(compacted_objects),
    )


def exercise_boundary_17_sales_groups(run, proof):
    """Empirically verify exact 17-sales-group Target::Sales output refusal independently of 1,024 rows / 32 orders."""
    run.ms140_sql = Q4_SQL
    run.ms140_target = 'sales'
    run.ms140_direct = False
    run.ms146 = False
    run.ms147 = True
    # 2 + 990 = 992 customers; 3 + 15 = 18 orders across 17 distinct regions (1,010 rows <= 1,024; 18 orders <= 32).
    run.sql(seed_unmatched_customers_sql(990))
    order_vals = ',\n  '.join(f'({201 + i}, {9 + i}, 1.00)' for i in range(15))
    run.sql(f'BEGIN;\nINSERT INTO orders (order_id, customer_id, amount) VALUES\n  {order_vals};\nCOMMIT;')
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
        f'ms147-v1/{run.bucket.name}/manifest/',
        f'ms147-v1/{run.bucket.name}/compactions/',
        f'ms147-v1/{run.bucket.name}/wal/',
    )
    guard = getattr(run, 'last_exit_guard', None)
    proof.require(exit_code != 0, '17-sales-group seed must fail closed under 16-group Target::Sales cap')
    proof.require(not stdout_text.strip(), 'failed 17-sales-group init must not emit ready banner')
    proof.require(
        len(nonempty_wal_objects) == 0 and len(compacted_objects) == 0,
        f'17-sales-group refusal committed data objects: wal={nonempty_wal_objects!r}, compacted={compacted_objects!r}',
    )
    proof.require(
        all(k.startswith(allowed_prefixes) for k in inventory),
        f'17-sales-group refusal wrote unexpected keys: {sorted(inventory)!r}',
    )
    proof.require(
        guard == 'sales output capacity',
        f'17-sales-group refusal triggered unexpected guard: {guard!r}',
    )
    proof.record(
        'ms147_boundary_17_sales_groups',
        attempted_seed_rows=1_010,
        attempted_seed_orders=18,
        attempted_sales_groups=17,
        exit_code=exit_code,
        refusal_guard=guard,
        elapsed_ns=elapsed_ns,
        bucket_objects_after_refusal=len(inventory),
        wal_fence_objects_after_refusal=len(wal_objects),
        nonempty_wal_objects_after_refusal=len(nonempty_wal_objects),
        wal_bytes_after_refusal=sum(wal_objects.values()),
        compacted_objects_after_refusal=len(compacted_objects),
    )


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--binary-sha256', required=True)
    parser.add_argument('--source-revision', required=True)
    parser.add_argument('--source-tree-sha256', required=True)
    parser.add_argument('--docker-daemon', default=DEFAULT_DAEMON)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--include-boundary-and-variations', action='store_true')
    parser.add_argument('--recovery-closeout', action='store_true')
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)

    preflight = ms147_preflight()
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
        if args.recovery_closeout:
            for name, fail_startup_list in (('healthy-control', False), ('list-failure', True)):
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
                        'ms147_closeout_case',
                        case=name,
                        arm='control32',
                        pair=0,
                        source_revision=args.source_revision,
                        source_tree_sha256=args.source_tree_sha256,
                        binary_sha256=args.binary_sha256,
                    )
                    exercise_fixture(run, base, proof, 'control32', 0, fail_startup_list)
                    if (proof.source_pin(proof.ROOT) != (args.source_revision, args.source_tree_sha256)
                            or hashlib.sha256(args.binary.read_bytes()).hexdigest() != args.binary_sha256
                            or run.bucket.mutation_truncated
                            or time.monotonic() >= campaign_deadline):
                        raise RuntimeError('closeout identity, trace coverage or deadline changed')
                ms145.check_exclusion(expected_daemon=args.docker_daemon)
            proof.record('ms147_closeout_complete', cases=2)
            return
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
                    'ms147_case',
                    case=case,
                    arm=arm,
                    pair=pair,
                    format='ms147-v1',
                    campaign='ms147',
                    deadline=campaign_deadline,
                )
                exercise_fixture(run, base, proof, arm, pair)
                if (proof.source_pin(proof.ROOT) != (args.source_revision, args.source_tree_sha256)
                        or hashlib.sha256(args.binary.read_bytes()).hexdigest() != args.binary_sha256
                        or run.bucket.mutation_truncated
                        or time.monotonic() >= campaign_deadline):
                    raise RuntimeError('campaign identity, trace coverage or deadline changed')
            ms145.check_exclusion(expected_daemon=args.docker_daemon)
            proof.require(time.monotonic() < campaign_deadline, 'cleanup exceeded deadline')
            proof.record('ms147_case_complete', case=case, arm=arm, pair=pair, campaign='ms147')

        if args.include_boundary_and_variations:
            def run_extra_fixture(fn):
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
                    fn(run, base, proof)
                    if (proof.source_pin(proof.ROOT) != (args.source_revision, args.source_tree_sha256)
                            or hashlib.sha256(args.binary.read_bytes()).hexdigest() != args.binary_sha256
                            or run.bucket.mutation_truncated
                            or time.monotonic() >= campaign_deadline):
                        raise RuntimeError('campaign identity, trace coverage or deadline changed')
                ms145.check_exclusion(expected_daemon=args.docker_daemon)
                proof.require(time.monotonic() < campaign_deadline, 'cleanup exceeded deadline')

            run_extra_fixture(lambda r, _b, p: exercise_boundary_1025(r, p))
            run_extra_fixture(exercise_lifecycle_variation)
            run_extra_fixture(exercise_affected_key_and_output_variation)
            run_extra_fixture(lambda r, _b, p: exercise_boundary_33_orders(r, p))
            run_extra_fixture(lambda r, _b, p: exercise_boundary_17_sales_groups(r, p))

        # Stage 3: deterministic static preflight refusal (never launches live 10,000-row run).
        print(json.dumps({'event': 'ms147_stage3_static_refusal', **preflight['stage3_static_refusal']}))


if __name__ == '__main__':
    main()
