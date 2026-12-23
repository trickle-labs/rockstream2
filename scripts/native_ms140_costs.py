"""Bounded matched MS-140 W5 economics fixture (campaign wrapper owns isolation)."""
import importlib.util
import resource
import time
from contextlib import ExitStack
from pathlib import Path

from native_lifecycle_costs import settle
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


def schedule():
    """Interleave three independent fresh fixtures per arm."""
    return [(arm, repetition) for repetition in range(3)
            for arm in ARMS[repetition:] + ARMS[:repetition]]


class Subscription(_driver.Subscription):
    pass


def exercise(run, base, proof, arm):
    """Run one fresh fixture; the caller interleaves arms and owns campaign bounds."""
    if arm not in ARMS:
        raise ValueError('unknown economics arm')
    equal, require, record = base.equal, proof.require, proof.record
    count = {'one': 1, 'three': 3, 'slow': 1, 'recovery': 1, 'expiry': 1}.get(arm, 0)
    clients = [Subscription(i, run.ms140_credentials[i], record) for i in range(count)]
    start = time.monotonic_ns()
    usage = resource.getrusage(resource.RUSAGE_SELF)
    b = base.B + 'INSERT INTO orders VALUES (103,2,7);'
    commit_timestamps = run.sql('SHOW track_commit_timestamp') == 'on'
    record('ms140_commit_clock', available=commit_timestamps, clock='PostgreSQL wall clock')
    record('ms140_economics_start', arm=arm, subscribers=count, warmup_start_ns=start)
    run.check_budget(20)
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
        next_offer = time.monotonic_ns()
        record('ms140_economics_warmup', arm=arm, elapsed_ns=next_offer-start, cut=state['cut'])
        for window in range(1, 4):
            window_start = time.monotonic_ns()
            held = None
            if arm == 'pin':
                held = ask(f'protect {window}')
                expected_rows = [[*row] for row, weight in sorted(sales(state).items()) for _ in range(weight)]
                equal(held, {'status': 'protected', 'id': window, 'cut': state['cut'], 'rows': expected_rows})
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
                    equal(ask(f'protected {window}'), held)
                if arm == 'recovery' and window == 1 and index == 1:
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
                    _driver.error(client.pull(ask, client.token), 'RS_CURSOR_EXPIRED')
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
                equal(ask(f'release {window}'), {'status': 'released', 'id': window})
            if clients and time.monotonic_ns() - renewal >= 5_000_000_000:
                require(time.monotonic_ns() - registration < 110_000_000_000, 'subscription hard lifetime margin exceeded')
                for client in clients:
                    equal(client.mutate(ask, 'renew'), {'status': 'renewed'})
                renewal = time.monotonic_ns()
            before = run.bucket.inventory()
            after, debt = settle(run, ask, proof, window, before)
            sample(ask, 'settled', window)
            record('ms140_economics_window', arm=arm, window=window,
                   elapsed_ns=time.monotonic_ns()-window_start, offered=4, published=4,
                   inventory_before=before, inventory_after=after, settled=debt)
        for client in clients:
            equal(client.mutate(ask, 'cancel'), {'status': 'cancelled'})
    end_usage = resource.getrusage(resource.RUSAGE_SELF)
    record('ms140_economics_complete', arm=arm, elapsed_ns=time.monotonic_ns()-start,
           supervisor_cpu_seconds=(end_usage.ru_utime+end_usage.ru_stime-usage.ru_utime-usage.ru_stime),
           supervisor_peak_rss=end_usage.ru_maxrss, transactions=12, logical_mutations=48)
