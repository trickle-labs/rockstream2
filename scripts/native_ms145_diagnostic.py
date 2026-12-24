"""Bounded 6-fixture alternating paired MS-145 diagnostic driver (docs/planning/ms145.md §4)."""
import argparse
from contextlib import ExitStack, redirect_stdout
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time

sys.dont_write_bytecode = True

from benchmark_native_overlap import RESULTS as BASE_RESULTS
from native_lifecycle_fixture import (
    DEFAULT_DAEMON,
    check_daemon,
    fixture,
    ids,
    local_endpoint,
    lock_fixture,
)
from native_ms130_oracle import SQL as MS130_SQL, snapshot, verify_view
from native_ms140_app import Client as AppClient
from native_ms140_costs import (
    DELIVERY_STATS,
    active_metadata,
    process_sample,
    settle,
)
from native_ms140_oracle import boundary, sales

ROOT = Path(__file__).resolve().parents[1]

SCHEDULE = (
    ('small', 0),
    ('large', 0),
    ('large', 1),
    ('small', 1),
    ('small', 2),
    ('large', 2),
)
WINDOW_OFFSETS = {
    1: (0, 1, 2, 3),
    2: (13, 14, 15, 16),
    3: (26, 27, 33, 34),
}
MAX_SCHEDULE_LATENESS_NS = 100_000_000
BOUNDARY_PREP_NS = 750_000_000
RECOVERY_DEADLINE_OFFSET_S = 33
COLD_INSPECT_DEADLINE_NS = 20_000_000_000
CAMPAIGN_TIMEOUT_S = 45 * 60
ADMISSION_MARGIN_S = 675

MAX_SOURCE_ROWS = 32
LOW_709_WAL_LIMIT = 21
SMALL_SEED_ROWS = 5
LARGE_UNMATCHED_START = 9
LARGE_UNMATCHED_END = 35  # exclusive -> 26 customers (9..34)
LARGE_SEED_ROWS = SMALL_SEED_ROWS + (LARGE_UNMATCHED_END - LARGE_UNMATCHED_START)  # 31
DISTINGUISHING_DELTA_ROWS = 1
# Low/709 post-drain WAL IDs (Window 3 after offline drain, zero Window 3 renewals):
# fence (1) + owner (1) + B ack (1) + D1 data/ack (2) + D2 data/ack (2) + protect/release (2) + cancel (1) = 10.
POST_DRAIN_WAL_IDS = 1 + 1 + 1 + 2 + 2 + 2 + 1

DISTINGUISHING_REGION = f'West-CH-Region-Unmatched-{LARGE_UNMATCHED_START:07d}'
DISTINGUISHING_SALES_ROW = (DISTINGUISHING_REGION, 1, '100')
Q4_QUERY_INDEX = 4
Q4_SQL = MS130_SQL[Q4_QUERY_INDEX - 1]

TX_A = (
    "UPDATE customers SET region='South' WHERE customer_id=1;"
    "UPDATE orders SET amount=25 WHERE order_id=102;"
    "INSERT INTO orders VALUES (104,2,4);"
    "DELETE FROM orders WHERE order_id=103;"
)
TX_B = (
    "UPDATE customers SET region='North' WHERE customer_id=1;"
    "UPDATE orders SET amount=20 WHERE order_id=102;"
    "DELETE FROM orders WHERE order_id=104;"
    "INSERT INTO orders VALUES (103,2,7);"
)
TX_D1 = "INSERT INTO orders VALUES (105,9,1);"
TX_D2 = "DELETE FROM orders WHERE order_id=105;"

KEYS_AB = [('C', 1), ('O', 102), ('O', 104), ('O', 103)]
KEYS_D = [('O', 105)]

WINDOW_TRANSACTIONS = {
    1: (('A', TX_A, KEYS_AB, 4), ('B', TX_B, KEYS_AB, 4), ('A', TX_A, KEYS_AB, 4), ('B', TX_B, KEYS_AB, 4)),
    2: (('A', TX_A, KEYS_AB, 4), ('B', TX_B, KEYS_AB, 4), ('A', TX_A, KEYS_AB, 4), ('B', TX_B, KEYS_AB, 4)),
    3: (('A', TX_A, KEYS_AB, 4), ('B', TX_B, KEYS_AB, 4), ('D1', TX_D1, KEYS_D, 1), ('D2', TX_D2, KEYS_D, 1)),
}


def seed_large_sql():
    """Return SQL seeding 26 unmatched customers with exact 32-byte UTF-8 regions."""
    values = []
    for customer_id in range(LARGE_UNMATCHED_START, LARGE_UNMATCHED_END):
        region = f'West-CH-Region-Unmatched-{customer_id:07d}'
        if len(region.encode('utf-8')) != 32:
            raise AssertionError(f'region {region!r} is not 32 UTF-8 bytes')
        values.append(f"({customer_id}, '{region}')")
    if len(values) != 26:
        raise AssertionError(f'expected 26 unmatched customers, got {len(values)}')
    return 'BEGIN;\nINSERT INTO customers (customer_id, region) VALUES\n  ' + ',\n  '.join(values) + ';\nCOMMIT;'


def preflight_check(small_rows, large_seed_rows, distinguishing_delta_rows, post_drain_wal_ids):
    """Enforce MS-145 row-capacity and Low/709 WAL-ID bounds before any fixture runs."""
    params = (
        ('small_rows', small_rows),
        ('large_seed_rows', large_seed_rows),
        ('distinguishing_delta_rows', distinguishing_delta_rows),
        ('post_drain_wal_ids', post_drain_wal_ids),
    )
    for name, value in params:
        if type(value) is not int or value < 0:
            raise ValueError(f'{name} must be a non-negative integer')
    if small_rows > MAX_SOURCE_ROWS:
        raise ValueError(f'small_rows {small_rows} exceeds {MAX_SOURCE_ROWS}-row cap')
    large_peak_rows = large_seed_rows + distinguishing_delta_rows
    if large_peak_rows > MAX_SOURCE_ROWS:
        raise ValueError(
            f'large peak rows {large_seed_rows} + {distinguishing_delta_rows} = {large_peak_rows} '
            f'exceeds {MAX_SOURCE_ROWS}-row cap'
        )
    if post_drain_wal_ids <= 0 or post_drain_wal_ids > LOW_709_WAL_LIMIT:
        raise ValueError(
            f'post_drain_wal_ids {post_drain_wal_ids} outside Low/709 cap 1..{LOW_709_WAL_LIMIT}'
        )
    return {
        'small_rows': small_rows,
        'large_seed_rows': large_seed_rows,
        'distinguishing_delta_rows': distinguishing_delta_rows,
        'large_peak_rows': large_peak_rows,
        'post_drain_wal_ids': post_drain_wal_ids,
        'low_709_wal_limit': LOW_709_WAL_LIMIT,
        'low_709_spare_wal_ids': LOW_709_WAL_LIMIT - post_drain_wal_ids,
    }


def ms145_preflight():
    """Validate the frozen MS-145 constants (31->32 peak images, 10/21 Low/709 WAL IDs)."""
    if POST_DRAIN_WAL_IDS != 10:
        raise ValueError(f'expected deterministic POST_DRAIN_WAL_IDS == 10, got {POST_DRAIN_WAL_IDS}')
    return preflight_check(SMALL_SEED_ROWS, LARGE_SEED_ROWS, DISTINGUISHING_DELTA_ROWS, POST_DRAIN_WAL_IDS)


def validate_schedule_point(
    origin_ns,
    target_offset_s,
    actual_offer_ns,
    max_lateness_ns=MAX_SCHEDULE_LATENESS_NS,
    *,
    previous_target_offset_s=None,
    previous_offer_ns=None,
):
    """Validate monotonic target offset and <= 100 ms lateness against immutable origin_ns."""
    if (type(origin_ns) is not int or origin_ns < 0
            or type(target_offset_s) not in (int, float)
            or type(actual_offer_ns) is not int or actual_offer_ns < 0
            or type(max_lateness_ns) is not int or max_lateness_ns < 0):
        raise ValueError('invalid schedule parameters')
    if target_offset_s < 0:
        raise RuntimeError('schedule lateness exceeded: negative target offset')
    if previous_target_offset_s is not None and target_offset_s <= previous_target_offset_s:
        raise RuntimeError('schedule lateness exceeded: non-monotonic target')
    if previous_offer_ns is not None and actual_offer_ns < previous_offer_ns:
        raise RuntimeError('schedule lateness exceeded: non-monotonic offer')
    target_ns = origin_ns + int(round(target_offset_s * 1_000_000_000))
    if actual_offer_ns < target_ns:
        raise RuntimeError('schedule lateness exceeded: offered before target')
    lateness_ns = actual_offer_ns - target_ns
    if lateness_ns > max_lateness_ns:
        raise RuntimeError('schedule lateness exceeded')
    return lateness_ns


def serialize_bag(bag):
    return [[list(row), weight] for row, weight in sorted(bag.items())]


def verify_distinguishing_cut(arm, q4_bag, sales_bag, initial_q4, initial_sales, image_count, label):
    """Assert exact D1 divergence (Large != Small) and D2 convergence back to seed bags."""
    if arm not in ('small', 'large'):
        raise ValueError(f'unknown arm {arm!r}')
    if label == 'D1':
        if arm == 'large':
            if image_count != 32:
                raise AssertionError(f'Large D1 expected 32 images, got {image_count}')
            if q4_bag.get((DISTINGUISHING_REGION,), 0) != 1:
                raise AssertionError('Large D1 missing distinguishing region in Q4 EXISTS')
            if sales_bag.get(DISTINGUISHING_SALES_ROW, 0) != 1:
                raise AssertionError('Large D1 missing distinguishing row in sales')
            expected_q4 = dict(initial_q4)
            expected_q4[(DISTINGUISHING_REGION,)] = expected_q4.get((DISTINGUISHING_REGION,), 0) + 1
            expected_sales = dict(initial_sales)
            expected_sales[DISTINGUISHING_SALES_ROW] = expected_sales.get(DISTINGUISHING_SALES_ROW, 0) + 1
            if dict(q4_bag) != expected_q4 or dict(sales_bag) != expected_sales:
                raise AssertionError('Large D1 unexpected bag delta')
        else:
            if image_count != 6:
                raise AssertionError(f'Small D1 expected 6 images, got {image_count}')
            if (DISTINGUISHING_REGION,) in q4_bag or DISTINGUISHING_SALES_ROW in sales_bag:
                raise AssertionError('Small D1 unexpectedly contains distinguishing region')
            if dict(q4_bag) != dict(initial_q4) or dict(sales_bag) != dict(initial_sales):
                raise AssertionError('Small D1 changed bags unexpectedly')
    elif label == 'D2':
        expected_images = 31 if arm == 'large' else 5
        if image_count != expected_images:
            raise AssertionError(f'{arm} D2 expected {expected_images} images, got {image_count}')
        if dict(q4_bag) != dict(initial_q4) or dict(sales_bag) != dict(initial_sales):
            raise AssertionError(f'{arm} D2 did not return to initial bags')
    else:
        raise ValueError(f'unexpected distinguishing label {label!r}')


class AppSubscription:
    """Real SQLite transactional client wrapper around native_ms140_app.Client."""

    def __init__(self, principal, credential, directory, record):
        self.principal = principal
        self.credential = credential
        self.directory = str(directory)
        self.record = record
        self.generation = 0
        self.request = 0
        self.token = None
        self.binding = None
        self.client = None
        self.boundary = None
        self.current_bag = {}
        self.previous_bag = {}

    def mutate(self, ask, operation, token=None):
        request = self.request + 1
        command = f'app {self.principal} {self.credential} {self.generation} {request} {operation}'
        start = time.monotonic_ns()
        result = ask(command + (f' {token}' if token is not None else ''))
        status = result.get('status') if type(result) is dict else None
        confirmed = status in ('registered', 'acked', 'cancelled', 'renewed')
        self.record(
            'ms145_control',
            slot=self.principal,
            operation=operation,
            request=request,
            latency_ns=time.monotonic_ns() - start,
            success=confirmed,
        )
        if confirmed:
            self.request = request
        return result

    def register(self, ask):
        result = self.mutate(ask, 'register')
        if (type(result) is not dict
                or set(result) != {'status', 'generation', 'token', 'binding'}
                or result['status'] != 'registered'
                or result['generation'] != self.generation + 1
                or any(type(result[k]) is not str or not result[k] for k in ('token', 'binding'))):
            raise AssertionError('registration failed')
        self.generation = result['generation']
        self.token = result['token']
        self.binding = result['binding']
        self.client = AppClient(self.directory, self.binding, ('sales',))
        return result

    def pull(self, ask, token):
        start = time.monotonic_ns()
        frame = ask(f'app {self.principal} {self.credential} {self.generation} 0 pull {token}')
        self.record(
            'ms145_pull',
            slot=self.principal,
            latency_ns=time.monotonic_ns() - start,
            encoded_json_bytes=len(json.dumps(frame, separators=(',', ':')).encode()),
        )
        return frame

    def unit(self, ask, state, snapshot=False, stop_after=None):
        token = self.token
        encoded_bytes = 0
        expected_boundary = boundary(state)
        duplicate = self.boundary == expected_boundary
        expected_bag = sales(state)
        old_bag = {} if snapshot else (self.previous_bag if duplicate else self.current_bag)
        expected_rows = [
            [*row, expected_bag.get(row, 0) - old_bag.get(row, 0)]
            for row in sorted(expected_bag.keys() | old_bag.keys())
            if expected_bag.get(row, 0) != old_bag.get(row, 0)
        ]
        observed_rows = []
        for index in range(16):
            value = self.pull(ask, token)
            if type(value) is not dict or 'error' in value:
                raise AssertionError(f'unexpected delivery error: {value!r}')
            if (value.get('sequence'), value.get('cut'), value.get('xid'), value.get('snapshot')) != (
                *expected_boundary,
                snapshot,
            ):
                raise AssertionError('wrong delivery boundary')
            encoded_bytes += len(json.dumps(value, separators=(',', ':')).encode())
            end = self.client.frame(value)
            if value['kind'] == 'rows':
                observed_rows.extend(value['rows'])
            token = value['token']
            if index == stop_after:
                self.record(
                    'ms145_signed_page',
                    slot=self.principal,
                    boundary=list(expected_boundary),
                    rows=observed_rows,
                    interrupted=True,
                )
                return token
            if end is not None:
                if observed_rows != expected_rows:
                    raise AssertionError('signed page differs from independent sales changes')
                actual_bag = self.client.bag('sales')
                if actual_bag != expected_bag or self.client.cursor != end:
                    raise AssertionError('SQLite client bag or cursor differs from independent sales')
                if not duplicate:
                    self.previous_bag = dict(self.current_bag)
                    self.current_bag = dict(actual_bag)
                self.boundary = expected_boundary
                self.token = end
                self.record(
                    'ms145_signed_page',
                    slot=self.principal,
                    boundary=list(expected_boundary),
                    rows=observed_rows,
                    interrupted=False,
                )
                self.record(
                    'ms145_applied',
                    slot=self.principal,
                    boundary=list(expected_boundary),
                    duplicate=duplicate,
                    snapshot=snapshot,
                    client_bag_verified=True,
                    rows=[[*row, weight] for row, weight in sorted(actual_bag.items())],
                )
                self.record(
                    'ms145_unit_bytes',
                    slot=self.principal,
                    boundary=list(expected_boundary),
                    encoded_json_bytes=encoded_bytes,
                    duplicate=duplicate,
                    snapshot=snapshot,
                )
                return end
        raise AssertionError('frame limit exceeded')

    def ack(self, ask):
        if self.mutate(ask, 'ack', self.token) != {'status': 'acked'}:
            raise AssertionError('acknowledgement failed')

    def renew(self, ask):
        if self.mutate(ask, 'renew') != {'status': 'renewed'}:
            raise AssertionError('renewal failed')

    def cancel(self, ask):
        if self.mutate(ask, 'cancel') != {'status': 'cancelled'}:
            raise AssertionError('cancellation failed')

    def close(self):
        if self.client is not None:
            self.client.close()
            self.client = None


def build_postgres_comparator_script(arm):
    """Build one persistent-connection SQL script timing all 12 cuts and 6 indexed queries."""
    if arm not in ('small', 'large'):
        raise ValueError(f'unknown comparator arm {arm!r}')
    expected_customers = 28 if arm == 'large' else 2
    q4_body = Q4_SQL.rstrip(';')
    lines = [
        f"""DO $$ BEGIN
            IF (SELECT count(*) FROM customers) <> {expected_customers}
               OR (SELECT count(*) FROM orders) <> 3 THEN
                RAISE EXCEPTION 'unexpected comparator seed state';
            END IF;
        END $$;""",
        'CREATE INDEX IF NOT EXISTS orders_customer_id_idx ON orders(customer_id);',
        'ANALYZE customers, orders;',
    ]
    for window in (1, 2, 3):
        for index, (label, dml, _keys, _mutations) in enumerate(WINDOW_TRANSACTIONS[window]):
            distinguishing = 'true' if label in ('D1', 'D2') else 'false'
            lines.extend([
                r'SELECT clock_timestamp() AS tx_t0 \gset',
                'BEGIN;',
                dml,
                'COMMIT;',
                r'SELECT clock_timestamp() AS tx_t1 \gset',
                r'SELECT clock_timestamp() AS q_t0 \gset',
                'BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;',
                (
                    "SELECT coalesce(json_agg(json_build_array(region, n, (amount * 100)::numeric(30,0)::text) "
                    f"ORDER BY region), '[]') AS r0 FROM ({BASE_RESULTS[0]}) AS q0(region, n, amount) \\gset"
                ),
                (
                    "SELECT coalesce(json_agg(json_build_array(region, n) "
                    f"ORDER BY region), '[]') AS r1 FROM ({BASE_RESULTS[1]}) AS q1(region, n) \\gset"
                ),
                (
                    "SELECT coalesce(json_agg(json_build_array(region, (amount * 100)::numeric(30,0)::text) "
                    f"ORDER BY region), '[]') AS r2 FROM ({BASE_RESULTS[2]}) AS q2(region, amount) \\gset"
                ),
                (
                    "SELECT coalesce(json_agg(json_build_array(region, n) "
                    f"ORDER BY region), '[]') AS r3 FROM ({BASE_RESULTS[3]}) AS q3(region, n) \\gset"
                ),
                (
                    "SELECT coalesce(json_agg(json_build_array(region, (amount * 100)::numeric(30,0)::text) "
                    f"ORDER BY region), '[]') AS r4 FROM ({BASE_RESULTS[4]}) AS q4(region, amount) \\gset"
                ),
                (
                    "SELECT coalesce(json_agg(region ORDER BY region), '[]') AS r5 "
                    f"FROM ({q4_body}) AS q5(region) \\gset"
                ),
                'COMMIT;',
                r'SELECT clock_timestamp() AS q_t1 \gset',
                (
                    "SELECT json_build_object("
                    f"'window', {window}, 'index', {index}, 'label', '{label}', "
                    f"'distinguishing', {distinguishing}, "
                    "'tx_us', round(extract(epoch from (:'tx_t1'::timestamptz - :'tx_t0'::timestamptz)) * 1000000.0)::bigint, "
                    "'recompute_us', round(extract(epoch from (:'q_t1'::timestamptz - :'q_t0'::timestamptz)) * 1000000.0)::bigint, "
                    "'sales_rows', :'r0'::json, "
                    "'q4_rows', :'r5'::json"
                    ");"
                ),
            ])
    return '\n'.join(lines) + '\n'


def _timing_summary(values):
    if not values:
        raise ValueError('empty timing series')
    return {
        'count': len(values),
        'min': min(values),
        'median': statistics.median(values),
        'max': max(values),
        'values': list(values),
    }


def parse_postgres_comparator_output(stdout, arm):
    """Parse and validate output from the persistent-connection PostgreSQL comparator."""
    if arm not in ('small', 'large'):
        raise ValueError(f'unknown comparator arm {arm!r}')
    rows = [json.loads(line) for line in stdout.splitlines() if line.strip()]
    if len(rows) != 12:
        raise ValueError(f'expected 12 comparator cuts, got {len(rows)}')
    cuts = []
    matched_tx, matched_recompute = [], []
    dist_tx, dist_recompute = [], []
    expected_seq = [(w, i, WINDOW_TRANSACTIONS[w][i][0]) for w in (1, 2, 3) for i in range(4)]
    for item, (exp_w, exp_i, exp_label) in zip(rows, expected_seq):
        if (item.get('window'), item.get('index'), item.get('label')) != (exp_w, exp_i, exp_label):
            raise ValueError(f'unexpected comparator cut identity: {item!r}')
        tx_us = item.get('tx_us')
        recompute_us = item.get('recompute_us')
        if type(tx_us) is not int or tx_us < 0 or type(recompute_us) is not int or recompute_us < 0:
            raise ValueError(f'invalid comparator timing: {item!r}')
        if exp_label == 'D1':
            q4_rows = item.get('q4_rows')
            sales_rows = item.get('sales_rows')
            has_q4 = DISTINGUISHING_REGION in (q4_rows or [])
            has_sales = list(DISTINGUISHING_SALES_ROW) in (sales_rows or [])
            if arm == 'large' and not (has_q4 and has_sales):
                raise ValueError('comparator Large D1 missing distinguishing row')
            if arm == 'small' and (has_q4 or has_sales):
                raise ValueError('comparator Small D1 unexpectedly contained distinguishing row')
        tx_ms = tx_us / 1000.0
        recompute_ms = recompute_us / 1000.0
        is_dist = exp_label in ('D1', 'D2')
        if is_dist:
            dist_tx.append(tx_ms)
            dist_recompute.append(recompute_ms)
        else:
            matched_tx.append(tx_ms)
            matched_recompute.append(recompute_ms)
        cuts.append({
            'window': exp_w,
            'index': exp_i,
            'label': exp_label,
            'distinguishing': is_dist,
            'tx_us': tx_us,
            'tx_ms': tx_ms,
            'recompute_us': recompute_us,
            'recompute_ms': recompute_ms,
        })
    return {
        'arm': arm,
        'connection_mode': 'persistent_psql_unix_socket',
        'index_created': 'orders_customer_id_idx',
        'query_count': 6,
        'warm_cache_bias': True,
        'guarantees': 'query_only_no_pi01_durability_or_delivery',
        'cuts': cuts,
        'matched_10': {
            'tx_ms': _timing_summary(matched_tx),
            'recompute_ms': _timing_summary(matched_recompute),
        },
        'distinguishing_2': {
            'tx_ms': _timing_summary(dist_tx),
            'recompute_ms': _timing_summary(dist_recompute),
        },
    }


def run_postgres_comparator(pg_socket, arm):
    """Run the matched 12-cut, 6-query persistent-connection PostgreSQL 18.7 comparator."""
    script = build_postgres_comparator_script(arm)
    env = {'PATH': os.environ['PATH'], 'LC_ALL': 'C', 'TZ': 'UTC'}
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
    return parse_postgres_comparator_output(result.stdout, arm)


def _sleep_until(target_ns):
    while True:
        remaining = target_ns - time.monotonic_ns()
        if remaining <= 0:
            return
        sleep_s = remaining / 1_000_000_000
        time.sleep(min(sleep_s, 0.05) if remaining > 2_000_000 else sleep_s)


def exercise(run, base, proof, arm, pair):
    """Execute one fresh MS-145 fixture (Small or Large) under the frozen §4 protocol."""
    if arm not in ('small', 'large') or type(pair) is not int or pair not in (0, 1, 2):
        raise ValueError(f'invalid MS-145 arm/pair: {(arm, pair)!r}')
    equal, require, record = base.equal, proof.require, proof.record
    preflight = ms145_preflight()
    run.ms140_sql = Q4_SQL
    run.ms140_target = 'sales'
    run.ms140_direct = False

    if arm == 'large':
        run.sql(seed_large_sql())

    commit_timestamps = run.sql('SHOW track_commit_timestamp') == 'on'
    require(commit_timestamps, 'track_commit_timestamp must be on')
    start_ns = time.monotonic_ns()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    record(
        'ms145_start',
        arm=arm,
        pair=pair,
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
        record('ms145_measure', **payload)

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
            and type(stats_access.get('head_serialized_bytes')) is int
            and stats_access['head_serialized_bytes'] >= 0,
            'head_serialized_bytes unavailable',
        )
        status_access = status.get('access') if type(status) is dict else None
        require(
            type(status) is dict
            and type(status.get('activation_work')) is int
            and status['activation_work'] >= 0,
            'activation_work unavailable',
        )
        record(
            'ms145_telemetry',
            arm=arm,
            pair=pair,
            phase=phase,
            window=window,
            index=index,
            activation_work=status['activation_work'],
            lifecycle_status=status.get('status'),
            lifecycle_operation=status.get('operation'),
            status_access=status_access,
            head_serialized_bytes=stats_access['head_serialized_bytes'],
            source_map_accesses=stats_access.get('source_map_accesses'),
            recovery_source_rows=stats_access.get('recovery_source_rows'),
            recovery_result_rows=stats_access.get('recovery_result_rows'),
            last_compacted=stats.get('last_compacted'),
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

    with tempfile.TemporaryDirectory(prefix='ms145-app-') as app_tmp:
        client_dir = Path(app_tmp) / 'client'
        client_dir.mkdir(mode=0o700)
        os.chmod(client_dir, 0o700)
        client = AppSubscription(0, run.ms140_credentials[0], client_dir, record)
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
                recovery_completed_ns = None
                origin_ns = None

                for window in (1, 2, 3):
                    initial_inventory = run.bucket.inventory()
                    offset = len(run.bucket.mutation_events)
                    window_start_ns = time.monotonic_ns()
                    measure('work_start', window, segment=1 if window == 3 else None)
                    if origin_ns is None:
                        origin_ns = time.monotonic_ns()
                        record(
                            'ms145_warmup',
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
                            initial_sales=serialize_bag(initial_sales),
                            initial_q4=serialize_bag(initial_q4),
                        )

                    for index, (label, sql_dml, keys, mutations) in enumerate(WINDOW_TRANSACTIONS[window]):
                        target_offset_s = WINDOW_OFFSETS[window][index]
                        target_ns = origin_ns + target_offset_s * 1_000_000_000
                        _sleep_until(target_ns)
                        offered_ns = time.monotonic_ns()
                        miss_ns = validate_schedule_point(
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
                            verify_distinguishing_cut(
                                arm,
                                q4_bag,
                                sales_bag,
                                initial_q4,
                                initial_sales,
                                len(state['lineage']['images']),
                                label,
                            )

                        record(
                            'ms145_transaction',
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
                            sales_bag=serialize_bag(sales_bag),
                            q4_bag=serialize_bag(q4_bag),
                        )

                        if window == 3 and index == 1:
                            # Confirm B published WITHOUT delivering/acking B before SIGKILL.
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

                            # Deliver B into existing SQLite client & ack B strictly before 33.0 s.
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
                                'ms145_delivery',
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
                                'ms145_recovery',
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
                            _sleep_until(d1_deadline_ns - BOUNDARY_PREP_NS)
                            measure('idle_end', window)
                            measure('work_start', window, segment=2)
                            continue

                        client.unit(ask, state)
                        detected_ns = time.monotonic_ns()
                        detected_wall_ns = time.time_ns()
                        client.ack(ask)
                        record(
                            'ms145_delivery',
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
                                'ms145_first_cold_update',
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

                    # Window 1: NO renew. Window 2: ONE unconditional renew. Window 3: ZERO renewals.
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
                        f"ms140-v2/{run.bucket.name}/compacted/{v['sst']['id']}.sst"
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
                        'ms145_window',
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
                        _sleep_until(next_window_target_ns - BOUNDARY_PREP_NS)
                        measure('idle_end', window)

                require(merged, 'no settled compaction with prior L0 disappearance')
                client.cancel(ask)
            measure('close', 3)
        finally:
            client.close()

    # Matched persistent-connection PostgreSQL 18.7 comparator after worker closes.
    comparator = run_postgres_comparator(run.root, arm)
    record('ms145_postgres_comparator', pair=pair, **comparator)

    end_usage = resource.getrusage(resource.RUSAGE_SELF)
    record(
        'ms145_complete',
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


def check_exclusion(expected_daemon=None):
    endpoint_ctx = (
        local_endpoint()
        if expected_daemon is None
        else local_endpoint(expected_daemon=expected_daemon)
    )
    with lock_fixture(), endpoint_ctx, socket.socket() as owner:
        if expected_daemon is None:
            check_daemon()
        else:
            check_daemon(expected_daemon=expected_daemon)
        if ids('container') or ids('network'):
            raise RuntimeError('unreconciled fixture')
        owner.bind(('127.0.0.1', 45483))


def validate_output_path(output_path):
    resolved = Path(output_path).resolve()
    root_resolved = ROOT.resolve()
    if resolved == root_resolved or root_resolved in resolved.parents:
        raise ValueError('private trace output must be outside the repository checkout')
    if not resolved.parent.is_dir():
        raise ValueError(f'output parent directory does not exist: {resolved.parent}')
    return resolved


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--binary-sha256', required=True)
    parser.add_argument('--source-revision', required=True)
    parser.add_argument('--source-tree-sha256', required=True)
    parser.add_argument('--docker-daemon', default=DEFAULT_DAEMON)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)

    ms145_preflight()
    output_path = validate_output_path(args.output)
    campaign_deadline = time.monotonic() + CAMPAIGN_TIMEOUT_S
    if time.monotonic() + ADMISSION_MARGIN_S >= campaign_deadline:
        raise RuntimeError('campaign admission deadline')

    def on_interrupt(_signum, _frame):
        raise InterruptedError('campaign interrupted')

    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, on_interrupt)

    fd = os.open(output_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as stream, redirect_stdout(stream):
        check_exclusion(expected_daemon=args.docker_daemon)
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
                    'ms145_case',
                    case=case,
                    arm=arm,
                    pair=pair,
                    campaign='ms145',
                    deadline=campaign_deadline,
                )
                exercise(run, base, proof, arm, pair)
                if (proof.source_pin(proof.ROOT) != (args.source_revision, args.source_tree_sha256)
                        or hashlib.sha256(args.binary.read_bytes()).hexdigest() != args.binary_sha256
                        or run.bucket.mutation_truncated
                        or time.monotonic() >= campaign_deadline):
                    raise RuntimeError('campaign identity, trace coverage or deadline changed')
            check_exclusion(expected_daemon=args.docker_daemon)
            proof.require(time.monotonic() < campaign_deadline, 'cleanup exceeded deadline')
            proof.record('ms145_case_complete', case=case, arm=arm, pair=pair, campaign='ms145')


if __name__ == '__main__':
    main()
