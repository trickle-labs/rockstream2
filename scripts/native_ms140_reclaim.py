"""MS-140 failed aged deletion and interrupted cold recovery schedule."""
import importlib.util
import json
import time
from pathlib import Path

from native_lifecycle_costs import settle
from native_ms130_oracle import SQL, snapshot, verify_view
from native_ms140_oracle import boundary, sales

_spec = importlib.util.spec_from_file_location(
    'ms140_reclaim_driver', Path(__file__).with_name('check-native-ms140.py'))
_driver = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_driver)

CASES = ('failed-aged-delete-recovery',)
FAILED_DELETE_STATUS = 403
LIVE_CHANGE = 'UPDATE orders SET amount=25 WHERE order_id=102;'
FOLLOWING_CHANGE = 'UPDATE orders SET amount=26 WHERE order_id=102;'


def _view(run, ask, state):
    bag = snapshot(run.sql, 1)
    verify_view(ask('view'), query=1, generation=1, plan='scan', cut=state['cut'],
                sequence=state['sequence'], bag=bag)


def _drain_low_896_to_709(run, proof, equal):
    _, drained = proof.drain_process(
        run, expected_files=2, expected_continuation='Low', expected_ready_tail=896,
        allow_prior_expiring=True)
    equal((drained['continuation'], drained['ready_tail']), ('Low', 709))
    return drained


def _stage_delete_sentinels(run, proof, cutoff_ms, required, equal, require):
    require(type(cutoff_ms) is int and cutoff_ms > 0, 'missing aged-object cutoff')
    before = run.bucket.inventory()
    require(len(before) + 2 <= 256 and sum(before.values()) < 16 << 20,
            'staged deletion sentinels exceed ordinary work limits')
    keys, newer = proof.seed_inventory(run, 256, sum(before.values()), cutoff_ms)
    eligible = set(keys)
    staged = run.bucket.inventory()
    require(eligible and eligible <= staged.keys() and newer in staged, 'staged deletion sentinel disappeared before fault')
    require(not eligible & required, 'eligible sentinel unexpectedly became protected')
    require(len(staged) == 256 and sum(staged.values()) < 16 << 20,
            'staged deletion sentinels exceed ordinary work limits')
    proof.record('ms140_reclaim_sentinels_staged', cutoff_ms=cutoff_ms,
                 eligible=sorted(eligible), newer=newer,
                 objects=len(staged), bytes=sum(staged.values()))
    return staged, eligible, newer


def _cold_inspect(run, base, proof, state):
    equal, require = base.equal, proof.require
    require(getattr(run, 'last_drain_reconciled', False),
            'predecessor was not excluded before cold inspection')
    started = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        value = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    elapsed = time.monotonic_ns() - started
    require(elapsed <= 20_000_000_000, 'cold inspection exceeded 20 seconds')
    observed = dict(value)
    view = observed.pop('view')
    lifecycle = observed.pop('lifecycle')
    proof.verify_inspection(observed, state, run.count)
    equal(lifecycle['status'], 'active')
    verify_view(view, query=1, generation=1, plan='scan', cut=state['cut'],
                sequence=state['sequence'], bag=snapshot(run.sql, 1))
    run.drain()
    proof.record('ms140_reclaim_cold', boundary=boundary(state), elapsed_ns=elapsed,
                 source_disabled=True, predecessor_excluded=True,
                 preceding_drain_tail=709, offline_drain_after_inspection=False)


def exercise(run, base, proof, case):
    """Exercise one real Silo deletion failure and cold recovery on fresh storage."""
    if case not in CASES:
        raise ValueError(f'unknown MS-140 reclamation case: {case}')
    if (run.count != 5 or getattr(run, 'ms140_target', None) != 'sales'
            or getattr(run, 'ms140_direct', None) is not False):
        raise ValueError('reclamation requires the five-result CDC sales fixture')

    equal, require, record = base.equal, proof.require, proof.record
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'sales', SQL[0], False
    consumer = _driver.Subscription(0, run.ms140_credentials[0], record)

    with run.process('init', fault='manual', kill=True) as (ask, _):
        ready = ask()
        current = run.snapshot()
        equal(ready, {'ready': current['cut']})
        run.observe(ask, current)
        equal(ask(f"build 1 0 {current['cut']}")['status'], 'pending')
        equal(ask('verify 1')['status'], 'verified')
        equal(ask(f"activate 1 {current['cut']}")['status'], 'active')
        _view(run, ask, current)

        # Use the real collection cutoff, then stage an old unreferenced SST so
        # automatic GC cannot consume the only delete-fault candidate first.
        current, cutoff_ms = proof.gc_boundary(run, current, ask)
        run.observe(ask, current)
        _view(run, ask, current)

        equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
        consumer.register(ask)
        consumer.unit(ask, current, snapshot=True)
        consumer.ack(ask)
        snapshot_token = consumer.token
        pin = ask('protect 1')
        pinned_rows = [[*row] for row, weight in sorted(sales(current).items()) for _ in range(weight)]
        equal(pin, {'status': 'protected', 'id': 1, 'cut': current['cut'], 'rows': pinned_rows})

        successor = run.change(current, LIVE_CHANGE, [('O', 102)])
        run.observe(ask, successor)
        _view(run, ask, successor)
        equal(ask('protected 1'), pin)
        ask('maintain')
        refs = ask('references')
        equal(refs['inventory']['verified_suffix_files'], 0)
        required = proof.reference_keys(run, refs)
        require(required, 'missing protected objects before collection')
        # The application can read the successor while the old protected cut remains pinned.
        consumer.unit(ask, successor)
        consumer.token = snapshot_token
        equal(ask('protected 1'), pin)

    inventory, eligible, newer = _stage_delete_sentinels(
        run, proof, cutoff_ms, required, equal, require)
    require(required <= inventory.keys() and newer not in required,
            'staged sentinels overlap or omit a protected dependency')

    time.sleep(1.2)
    failures_before = run.bucket.stats()['failed_deletes']
    event_start = len(run.bucket.mutation_events)
    run.bucket.arm('deletes')
    try:
        run.reject('after offline collection', mode='inspect-stale')
    finally:
        run.bucket.release()
    run.expected_failed_deletes = run.bucket.stats()['failed_deletes']
    run.drain()
    failures = run.bucket.stats()['failed_deletes'] - failures_before
    events = run.bucket.mutation_events[event_start:]
    failed_keys = {
        key for event in events
        if event['method'] in ('DELETE', 'MULTI_DELETE')
        and event.get('status') == FAILED_DELETE_STATUS
        for key in event['keys']
    }
    require(failures > 0 and eligible & failed_keys,
            'real aged Silo deletion fault did not hit an eligible object')
    after_failure = proof.assert_failed_delete_inventory(run, inventory, eligible, newer)
    require(required <= after_failure.keys(), 'failed deletion removed a protected dependency')
    require(len(after_failure) >= 192, 'failure released pressure')
    record('ms140_reclaim_delete_failed', attempts=failures, mode='inspect-stale',
           eligible=sorted(eligible), newer=newer, failed_keys=sorted(eligible & failed_keys),
           protected=sorted(required), objects_before=len(inventory),
           objects_after_failure=len(after_failure), bytes_before=sum(inventory.values()),
           bytes_after_failure=sum(after_failure.values()))
    run.reject('after offline collection', mode='inspect-stale')
    run.drain()
    cleaned = run.bucket.inventory()
    attempts = run.bucket.mutation_events[event_start:]
    require(not any(e['method'] == 'PUT' and any('/wal/' in k for k in e['keys'])
                    for e in attempts), 'cleanup wrote WAL')
    deleted = {k for e in attempts if e['method'] in ('DELETE', 'MULTI_DELETE')
               and e['status'] in (200, 204) and e['delivery'] == 'delivered'
               and e['outcome'] == 'response' for k in e['keys']
               if e['before'][k] is not None and e['after'][k] is None}
    require(len(cleaned) < 192 and eligible <= deleted
            and eligible.isdisjoint(cleaned) and newer in cleaned,
            'offline cleanup failed to retire only eligible debt')
    record('ms140_reclaim_cleanup', objects=len(cleaned), removed=len(eligible))

    # Interrupt the next cold owner recovery at its durable boundary.
    with run.worker('inspect-stale', fault='owner-durable') as child:
        owner_epoch = base.line(child.stderr)
        require(owner_epoch.startswith('OWNER_EPOCH '), 'missing owner epoch')
        equal(base.line(child.stderr), 'HIT owner-durable')
        child.kill()
        equal(child.wait(timeout=5), -9)
    record('ms140_reclaim_recovery_interrupted', site='owner-durable',
           mode='inspect-stale', owner_epoch=owner_epoch, cut=successor['cut'])
    run.drain()
    drained = _drain_low_896_to_709(run, proof, equal)
    proof.record('ms140_reclaim_low_drain', continuation=drained['continuation'],
                 ready_tail_before=896, ready_tail_after=drained['ready_tail'])

    time.sleep(1.2)
    _cold_inspect(run, base, proof, successor)

    with run.process('resume', fault='manual') as (ask, _):
        equal(ask(), {'ready': successor['cut']})
        refs = ask('references')
        equal(refs['recovery'], {'continuation': 'Low', 'ready_tail': 328})
        record('ms140_reclaim_low_reopen', continuation='Low', ready_tail=328)
        run.observe(ask, successor)
        _view(run, ask, successor)
        equal(ask('protected 1'), pin)
        consumer.token = snapshot_token
        consumer.unit(ask, successor)
        require(consumer.client.bag == sales(successor),
                'consumer replay differs from the recovered cut')
        consumer.ack(ask)

        following = run.change(successor, FOLLOWING_CHANGE, [('O', 102)])
        run.observe(ask, following)
        _view(run, ask, following)
        consumer.unit(ask, following)
        require(consumer.client.bag == sales(following),
                'consumer first update differs from the recovered cut')
        consumer.ack(ask)
        equal(ask('protected 1'), pin)
        record('ms140_reclaim_first_update', before=boundary(successor), after=boundary(following),
               consumer=boundary(following), protected=boundary(current))

        equal(ask('release 1'), {'status': 'released', 'id': 1})
        equal(consumer.mutate(ask, 'cancel'), {'status': 'cancelled'})
        before_settlement = run.bucket.inventory()
        settled, debt = settle(run, ask, proof, 1, before_settlement)
        final_refs = proof.reference_keys(run, ask('references'))
        require(final_refs <= settled.keys(), 'current protected objects missing after settlement')
        require(eligible.isdisjoint(settled), 'aged object remained after bounded reclamation')
        require(newer in settled, 'not-yet-aged sentinel was reclaimed')
        require(len(settled) < 18 and sum(settled.values()) < 13 * (1 << 20) // 4,
                'settlement exceeded accepted object or byte ceiling')
        record('ms140_reclaim_settled', objects=len(settled), bytes=sum(settled.values()),
               reclaimed=sorted(eligible), retained_newer=newer, debt=debt)
