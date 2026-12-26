"""Bounded matched MS-140 W5 economics fixture (campaign wrapper owns isolation)."""
import importlib.util
import resource
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

from native_lifecycle_costs import settle as settle_storage
from native_ms140_client import Client
from native_ms140_oracle import sales
from native_ms130_oracle import snapshot, verify_view

_spec = importlib.util.spec_from_file_location('ms140_discriminator', Path(__file__).with_name('check-native-ms140.py'))
_driver = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_driver)

ARMS = ('absent', 'zero', 'one', 'three', 'slow', 'recovery', 'expiry', 'pin')
A = ("UPDATE customers SET region='South' WHERE customer_id=1;"
     "UPDATE orders SET amount=25 WHERE order_id=102;"
     "INSERT INTO orders VALUES (104,2,4); DELETE FROM orders WHERE order_id=103;")
KEYS = [('C', 1), ('O', 102), ('O', 104), ('O', 103)]
DELIVERY_STATS = ('delivery_record_bytes', 'delivery_versions', 'delivery_history_bytes',
                  'delivery_metadata_bytes', 'delivery_live')


def confirmed(event):
    return (event['outcome'] == 'response' and event['delivery'] == 'delivered'
            and event['status'] in (200, 204))


def settle(run, ask, proof, window, baseline):
    # Automatic GC can finish before the final source observation.
    initial, offset, pin_id, state = baseline
    bucket = run.bucket
    previous = {k for k, n in initial.items() if '/wal/' in k and n}
    written = {}
    for event in bucket.mutation_events[offset:]:
        if event['method'] == 'PUT' and confirmed(event):
            key, = event['keys']
            size = event['request_bytes']
            if '/wal/' in key and size:
                proof.require(key not in initial and key not in written and
                              event['before'][key] is None and event['after'][key] == size,
                              'unexpected WAL replacement')
                written[key] = size
    proof.require(len(written) >= 4 and not bucket.mutation_truncated, 'missing window WAL writes')
    frontier = set()

    def check_cut(listing):
        frontier.update(read_at_drain(run, ask, proof, window, listing, pin_id, state))

    last, debt = settle_storage(run, ask, proof, window, written, midpoint=check_cut)
    reclaimed = written.keys() - last.keys()
    removed = {k for event in bucket.mutation_events[offset:]
               if event['method'] in ('MULTI_DELETE', 'DELETE') and confirmed(event)
               for k in event['keys'] if event['before'][k] and event['after'][k] is None}
    proof.require(not bucket.mutation_truncated and not previous.intersection(last)
                  and previous | reclaimed <= removed, 'missing physical WAL deletion')
    proof.require(frontier <= removed and not frontier.intersection(last),
                  'compacted L0 remained after checkpoint')
    proof.record('ms140_economics_reclamation', window=window, inventory_start=initial,
                 retired_frontier=sorted(frontier),
                 written_wal=sorted(written), previous_wal=sorted(previous),
                 reclaimed_wal=sorted(reclaimed))
    return last, debt


def _namespace(run):
    if getattr(run, 'ms146', False) and getattr(run, 'ms147', False):
        raise AssertionError('ms146 and ms147 are mutually exclusive')
    if getattr(run, 'ms147', False):
        return 'ms147-v1'
    return 'ms146-v1' if getattr(run, 'ms146', False) else 'ms140-v2'


def read_at_drain(run, ask, proof, window, listing, pin_id, state):
    """Verify the terminal cut on every arm. A new L0 can retire a prior GC watermark."""
    started = time.monotonic_ns()
    refs = ask('references')
    proof.check_id_highwater_sample(refs)
    required = proof.reference_keys(run, refs) | active_metadata(run, refs)
    proof.require(required <= listing.keys(), 'protected reference missing during drain')
    head, gc = refs['head'], refs['gc']
    stats = ask('stats')
    frontier = set()
    if not head['l0']:
        marker = stats['last_compacted']
        cutoff = proof.gc_cutoff_ms(gc, int(time.time() * 1000))
        key = f'{_namespace(run)}/{run.bucket.name}/compacted/{marker}.sst'
        unused = {k for k in listing.keys() - required if '/compacted/' in k}
        checks = dict(completed=bool(marker and head['compacted'] and not gc['l0_ids']),
                      marker_cut=bool(marker and proof.ulid_timestamp_ms(marker) == gc['newest_l0_ms'] == cutoff),
                      job_cut=cutoff is not None and gc['compaction_low_watermark_ms'] > cutoff,
                      sole_unused=unused == {key},
                      stored=key in listing and any(m['method'] == 'PUT' and m['keys'] == [key] and confirmed(m)
                              and m['after'][key] == listing[key] > 0 for m in run.bucket.mutation_events))
        proof.record('ms140_watermark_check', window=window, marker=marker, cutoff_ms=cutoff,
                     checks=checks, checkpoints=head.get('checkpoints'), gc=gc,
                     protected=sorted(required), inventory=listing)
        proof.require(all(checks.values()), 'missing or ambiguous compacted L0 watermark')
        frontier.add(key)
    expected = {'status': 'protected', 'id': pin_id, 'cut': state['cut'],
                'rows': [list(row) for row, n in sorted(sales(state).items()) for _ in range(n)]}
    proof.require(ask(f'protect {pin_id}') == expected and ask(f'protected {pin_id}') == expected
                  and ask(f'release {pin_id}') == {'status': 'released', 'id': pin_id},
                  'drain cut or release mismatch')
    if frontier:
        ask('maintain')
    proof.record('ms140_drain_read', window=window, cut=state['cut'], inventory=listing,
                 last_compacted=stats['last_compacted'], gc=gc, frontier=sorted(frontier),
                 elapsed_ns=time.monotonic_ns() - started)
    return frontier


def active_metadata(run, refs):
    # SlateDB retains the floor itself as well as the verified replay suffix.
    prefix = f'{_namespace(run)}/{run.bucket.name}/'
    floor = refs['head']['replay_after_wal_id']
    suffix = refs['inventory']['verified_suffix_files']
    revision = refs['highwaters']['compactions_revision']
    return {prefix + f'compactions/{revision:020}.compactions',
            prefix + 'gc/compactions.boundary', prefix + 'gc/manifest.boundary',
            *(prefix + f'wal/{i:020}.sst' for i in range(max(1, floor), floor + suffix + 1))}


def schedule():
    """Interleave three independent fresh fixtures per arm."""
    return [(arm, repetition) for repetition in range(3)
            for arm in ARMS[repetition:] + ARMS[:repetition]]


class Subscription(_driver.Subscription):
    pass


def process_sample(run):
    """Sample only named fixture processes; missing samples remain explicit."""
    result = {'worker': None, 'postgres_postmaster': None, 'silo_cgroup': None}
    try:
        pg_pid = int((run.root / 'pg' / 'postmaster.pid').read_text().splitlines()[0])
    except (AttributeError, OSError, ValueError, IndexError):
        pg_pid = None
    for role, pid in (('worker', getattr(run, 'worker_pid', None)), ('postgres_postmaster', pg_pid)):
        if type(pid) is not int or pid <= 0:
            continue
        try:
            sample = subprocess.run(['ps', '-o', 'pid=,ppid=,time=,rss=', '-p', str(pid)],
                                    capture_output=True, text=True, timeout=2, check=True).stdout.split()
            if len(sample) == 4 and int(sample[0]) == pid:
                result[role] = {'pid': pid, 'ppid': int(sample[1]), 'cpu_time': sample[2],
                                'rss_kib': int(sample[3])}
        except (OSError, subprocess.SubprocessError, ValueError):
            pass
    silo = getattr(run, 'silo_id', None)
    if isinstance(silo, str) and len(silo) == 64 and all(c in '0123456789abcdef' for c in silo):
        try:
            value = subprocess.run(['docker', 'exec', silo, 'cat', '/sys/fs/cgroup/cpu.stat',
                                    '/sys/fs/cgroup/memory.peak'], capture_output=True, text=True,
                                   timeout=3, check=True).stdout
            result['silo_cgroup'] = value[:4096]
        except (OSError, subprocess.SubprocessError):
            pass
    return result


RECOVERY_WINDOW = 3


def recovery_budget(window):
    # Low/709 funds 21 WAL IDs. Fence, owner, B ack, cancel, then data/ack pairs
    # and one renewal plus protect/release in each remaining settlement.
    remaining = 4 - window
    writes = 4 + 2 * (remaining * 4 - 2) + 3 * remaining
    if not 1 <= window <= 3 or writes > 21:
        raise ValueError('unfunded Low/709 recovery schedule')
    return writes


def exercise(run, base, proof, arm):
    """Run one fresh fixture; the caller interleaves arms and owns campaign bounds."""
    if arm not in ARMS:
        raise ValueError('unknown economics arm')
    equal, require, record = base.equal, proof.require, proof.record
    count = {'one': 1, 'three': 3, 'slow': 1, 'recovery': 1, 'expiry': 1}.get(arm, 0)
    if arm == 'recovery':
        record('ms140_economics_reservation', window=RECOVERY_WINDOW,
               wal_ids=recovery_budget(RECOVERY_WINDOW), available=21)
    clients = [Subscription(i, run.ms140_credentials[i], record) for i in range(count)]
    start = time.monotonic_ns()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    b = base.B + 'INSERT INTO orders VALUES (103,2,7);'
    commit_timestamps = run.sql('SHOW track_commit_timestamp') == 'on'
    record('ms140_commit_clock', available=commit_timestamps, clock='PostgreSQL wall clock')
    record('ms140_economics_start', arm=arm, subscribers=count, warmup_start_ns=start)
    run.check_budget(20)
    def measure(phase, window):
        current = resource.getrusage(resource.RUSAGE_SELF)
        bucket_stats = getattr(run.bucket, 'stats', None)
        record('ms140_economics_measure', arm=arm, phase=phase, window=window,
               monotonic_ns=time.monotonic_ns(),
               supervisor_cpu_seconds=current.ru_utime + current.ru_stime,
               supervisor_process_peak_rss=current.ru_maxrss,
               object_counters=bucket_stats() if bucket_stats else None,
               process_roles=process_sample(run))

    measure('start', 0)
    previous_debt = None
    previous_unreferenced = None
    previous_eligible = None
    previous_pending = None
    prior_l0 = set()
    merged = False
    def sample(ask, phase, window, index=None):
        stats = ask('stats')
        require(all(type(stats.get(key)) is int and stats[key] >= 0 for key in DELIVERY_STATS),
                'delivery accounting unavailable')
        record('ms140_economics_delivery_state', arm=arm, phase=phase, window=window,
               index=index, **{key: stats[key] for key in DELIVERY_STATS})

    with ExitStack() as stack:
        ask, _ = stack.enter_context(run.process('init', fault='manual', kill=arm == 'recovery'))
        ready = ask()
        state = run.snapshot()
        equal(ready, {'ready': state['cut']})
        run.observe(ask, state)
        initial = sales(state)
        if arm != 'absent':
            equal(ask(f"build 1 0 {state['cut']}")['status'], 'pending')
            equal(ask('verify 1')['status'], 'verified')
            equal(ask(f"activate 1 {state['cut']}")['status'], 'active')
        registration = None
        renewal = None
        for client in clients:
            equal(ask(f'grant {client.principal} 1 1'), {'status': 'granted', 'revision': 1})
            client.register(ask)
            registration = time.monotonic_ns()
            renewal = registration
            client.unit(ask, state, snapshot=True)
            client.ack(ask)
        sample(ask, 'warmup', 0)
        measure('warmup_end', 0)
        next_offer = time.monotonic_ns()
        record('ms140_economics_warmup', arm=arm, elapsed_ns=next_offer-start, cut=state['cut'])
        for window in range(1, 4):
            initial_inventory = run.bucket.inventory()
            offset = len(run.bucket.mutation_events)
            measure('window_start', window)
            window_start = time.monotonic_ns()
            held = None
            if arm == 'pin':
                hold_id = 2 * window - 1
                held = ask(f'protect {hold_id}')
                expected_rows = [[*row] for row, weight in sorted(sales(state).items()) for _ in range(weight)]
                equal(held, {'status': 'protected', 'id': hold_id, 'cut': state['cut'], 'rows': expected_rows})
            points = []
            for index, sql in enumerate((A, b, A, b)):
                now = time.monotonic_ns()
                if now < next_offer:
                    time.sleep((next_offer-now)/1_000_000_000)
                offered = time.monotonic_ns()
                miss = max(0, offered-next_offer)
                next_offer = offered + 1_000_000_000
                if clients:
                    require(offered - renewal < 55_000_000_000 and offered - registration < 110_000_000_000,
                            'subscription lifetime margin exceeded')
                prior = state
                state = run.change(prior, sql, KEYS)
                captured = time.monotonic_ns()
                xid = state['lineage']['receipt'][1]
                commit_ns = None
                if commit_timestamps:
                    raw = run.sql(f"SELECT (extract(epoch from pg_xact_commit_timestamp('{xid}'::xid))*1000000000)::numeric(30,0)")
                    require(raw.isdigit(), 'source commit timestamp unavailable')
                    commit_ns = int(raw)
                run.observe(ask, state)
                sales(state)
                if arm != 'absent':
                    verify_view(ask('view'), query=1, generation=1, plan='scan',
                                cut=state['cut'], sequence=state['sequence'], bag=snapshot(run.sql, 1))
                read = time.monotonic_ns()
                read_wall = time.time_ns()
                points.append((state, offered, commit_ns))
                record('ms140_economics_transaction', arm=arm, window=window, index=index,
                       offered_ns=offered, schedule_miss_ns=miss, mutations=4,
                       cut=state['cut'], sequence=state['sequence'],
                       source_capture_ns=captured-offered, offer_to_verified_read_ns=read-offered,
                       source_commit_unix_ns=commit_ns, verified_read_unix_ns=read_wall,
                       commit_to_read_ns=None if commit_ns is None else read_wall-commit_ns)
                if held is not None:
                    equal(ask(f'protected {hold_id}'), held)
                if arm == 'recovery' and window == RECOVERY_WINDOW and index == 1:
                    measure('recovery_start', window)
                    stack.close()
                    cold = time.monotonic_ns()
                    with run.worker('inspect-stale') as child:
                        import json
                        observed = json.loads(base.line(child.stdout))
                        equal(child.wait(timeout=20), 0)
                        equal(child.stdout.read(1), '')
                    require(time.monotonic_ns()-cold <= 20_000_000_000, 'cold inspection deadline')
                    view = observed.pop('view')
                    lifecycle = observed.pop('lifecycle')
                    proof.verify_inspection(observed, state, run.count)
                    equal(lifecycle['status'], 'active')
                    verify_view(view, query=1, generation=1, plan='scan', cut=state['cut'],
                                sequence=state['sequence'], bag=snapshot(run.sql, 1))
                    run.drain()
                    proof.drain_process(run, expected_files=0, expected_continuation='Low',
                                        expected_ready_tail=896, allow_prior_expiring=True)
                    time.sleep(1.2)
                    ask, _ = stack.enter_context(run.process(fault='manual'))
                    equal(ask(), {'ready': state['cut']})
                    run.observe(ask, state)
                    measure('recovery_end', window)
                    record('ms140_economics_recovery', elapsed_ns=time.monotonic_ns()-cold,
                           cut=state['cut'])
                if arm not in ('slow', 'expiry'):
                    for client in clients:
                        client.unit(ask, state)
                        detected = time.monotonic_ns()
                        detected_wall = time.time_ns()
                        client.ack(ask)
                        record('ms140_economics_delivery', window=window, index=index,
                               slot=client.principal, offer_to_client_ns=detected-offered,
                               client_unix_ns=detected_wall,
                               commit_to_client_ns=None if commit_ns is None else detected_wall-commit_ns)
                elif arm == 'slow' and index == 2:
                    for point, point_offered, point_commit in points:
                        replay_start = time.monotonic_ns()
                        clients[0].unit(ask, point)
                        detected = time.monotonic_ns()
                        detected_wall = time.time_ns()
                        clients[0].ack(ask)
                        record('ms140_economics_replay', window=window, cut=point['cut'],
                               elapsed_ns=detected-replay_start, offer_to_client_ns=detected-point_offered,
                               client_unix_ns=detected_wall,
                               commit_to_client_ns=None if point_commit is None else detected_wall-point_commit)
                elif arm == 'slow' and index == 3:
                    clients[0].unit(ask, state)
                    detected = time.monotonic_ns()
                    detected_wall = time.time_ns()
                    clients[0].ack(ask)
                    record('ms140_economics_delivery', window=window, index=index, slot=0,
                           offer_to_client_ns=detected-offered, client_unix_ns=detected_wall,
                           commit_to_client_ns=None if commit_ns is None else detected_wall-commit_ns)
                elif arm == 'expiry' and index == 3:
                    client = clients[0]
                    expiry_start = time.monotonic_ns()
                    expired = client.pull(ask, client.token)
                    _driver.error(expired, 'RS_CURSOR_EXPIRED')
                    require(expired.get('sqlstate') == '55000' and expired.get('resnapshot') is True,
                            'expiry did not require resnapshot')
                    record('ms140_economics_expiry', window=window,
                           sqlstate=expired.get('sqlstate'), resnapshot=expired.get('resnapshot'))
                    # The fourth one-second offer occurs at least three seconds after registration;
                    # wait until the persisted five-second registration throttle has elapsed.
                    wait_until = registration + 5_000_000_000
                    if time.monotonic_ns() < wait_until:
                        time.sleep((wait_until-time.monotonic_ns())/1_000_000_000)
                    old_token = client.token
                    client.register(ask)
                    _driver.error(client.pull(ask, old_token))
                    registration = time.monotonic_ns()
                    renewal = registration
                    client.unit(ask, state, snapshot=True)
                    client.ack(ask)
                    record('ms140_economics_resnapshot', window=window, cut=state['cut'],
                           elapsed_ns=time.monotonic_ns()-expiry_start)
                sample(ask, 'transaction', window, index)
            require(sales(points[0][0]) == sales(points[2][0]) and sales(points[1][0]) == initial
                    and sales(points[3][0]) == initial and len({p[0]['cut'] for p in points}) == 4,
                    'W5 equal bags or distinct cuts violated')
            if held is not None:
                equal(ask(f'release {hold_id}'), {'status': 'released', 'id': hold_id})
            if clients and time.monotonic_ns() - renewal >= 5_000_000_000:
                require(time.monotonic_ns() - registration < 110_000_000_000, 'subscription hard lifetime margin exceeded')
                for client in clients:
                    equal(client.mutate(ask, 'renew'), {'status': 'renewed'})
                renewal = time.monotonic_ns()
            measure('drain_start', window)
            before = run.bucket.inventory()
            pin_id = window * 2 if arm == 'pin' else window
            after, debt = settle(run, ask, proof, window, (initial_inventory, offset, pin_id, state))
            sample(ask, 'settled', window)
            refs = ask('references')
            highwaters = proof.check_id_highwater_sample(refs)
            required = proof.reference_keys(run, refs) | active_metadata(run, refs)
            inventory = run.bucket.inventory()
            require(inventory == after, 'settled inventory changed during verification')
            require(required <= inventory.keys(), 'protected references missing after settlement')
            require(len(inventory) < 18 and sum(inventory.values()) < 13 * (1 << 20) // 4,
                    'settled inventory ceiling')
            require(not run.bucket.mutation_truncated, 'mutation trace truncated')
            pending = {key for event in run.bucket.mutation_events
                       if event['method'] in ('DELETE', 'MULTI_DELETE')
                       for key in event['keys'] if key in inventory}
            unreferenced = {key: size for key, size in inventory.items() if key not in required}
            gc = refs['gc']
            cutoff = proof.gc_cutoff_ms(gc, int(time.time() * 1000))
            require(cutoff is not None or not any('/compacted/' in k for k in unreferenced),
                    'cannot classify unused SSTs before first completed compaction')
            eligible = {key: size for key, size in unreferenced.items()
                        if '/compacted/' in key and cutoff is not None
                        and proof.ulid_timestamp_ms(Path(key).stem) < cutoff}
            debt_now = (len(unreferenced), sum(unreferenced.values()))
            eligible_now = (len(eligible), sum(eligible.values()))
            pending_now = (len(pending), sum(inventory[key] for key in pending))
            record('ms140_economics_references', window=window, highwaters=highwaters,
                   replay_after_wal_id=refs['head']['replay_after_wal_id'],
                   verified_suffix_files=refs['inventory']['verified_suffix_files'],
                   protected=sorted(required), inventory=inventory, l0=refs['head']['l0'],
                   compacted=refs['head']['compacted'], gc=gc, delete_attempts_still_present=sorted(pending),
                   pending_delete_queue='unavailable', unreferenced=unreferenced, eligible_ssts=eligible,
                   cutoff_ms=cutoff)
            require(previous_unreferenced is None or
                    (debt_now[0] <= previous_unreferenced[0] and debt_now[1] <= previous_unreferenced[1]),
                    'unexplained settled debt growth')
            require(previous_eligible is None or
                    (eligible_now[0] <= previous_eligible[0] and eligible_now[1] <= previous_eligible[1]),
                    'eligible settled debt growth')
            require(previous_pending is None or
                    (pending_now[0] <= previous_pending[0] and pending_now[1] <= previous_pending[1]),
                    'pending deletion growth')
            previous_unreferenced, previous_eligible, previous_pending = debt_now, eligible_now, pending_now
            if refs['head']['compacted'] and prior_l0 - inventory.keys():
                merged = True
            prior_l0.update(f"{_namespace(run)}/{run.bucket.name}/compacted/{v['sst']['id']}.sst" for v in refs['head']['l0'])
            measure('drain_end', window)
            record('ms140_economics_debt', window=window, objects=len(after), bytes=sum(after.values()),
                   object_delta=None if previous_debt is None else len(after)-previous_debt[0],
                   byte_delta=None if previous_debt is None else sum(after.values())-previous_debt[1])
            previous_debt = (len(after), sum(after.values()))
            record('ms140_economics_window', arm=arm, window=window,
                   elapsed_ns=time.monotonic_ns()-window_start, offered=4, published=4,
                   inventory_before=before, inventory_after=after, settled=debt)
        require(merged, 'no settled compaction with prior L0 disappearance')
        measure('cancellation_start', 3)
        for client in clients:
            equal(client.mutate(ask, 'cancel'), {'status': 'cancelled'})
    measure('worker_closed', 3)
    end_usage = resource.getrusage(resource.RUSAGE_SELF)
    record('ms140_economics_complete', arm=arm, elapsed_ns=time.monotonic_ns()-start,
           supervisor_cpu_seconds=(end_usage.ru_utime+end_usage.ru_stime-usage.ru_utime-usage.ru_stime),
           supervisor_peak_rss=end_usage.ru_maxrss, transactions=12, logical_mutations=48)
