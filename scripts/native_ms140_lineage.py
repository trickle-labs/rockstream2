"""Bounded MS-140 source-discontinuity and stale-head schedule."""
import json
import time

from native_ms140_oracle import boundary, sales

CASES = ('idle_timeout', 'wal_removed')
DISCONTINUITY = 'UPDATE orders SET amount=26 WHERE order_id=102;'

SLOT_STATE = """
    SELECT json_build_object('inactive',NOT active AND active_pid IS NULL,
        'since',inactive_since,'reason',invalidation_reason,'status',wal_status,
        'confirmed',confirmed_flush_lsn-'0/0','insert',pg_current_wal_insert_lsn()-'0/0')
    FROM pg_replication_slots WHERE slot_name='wfslot' AND database=current_database()
      AND slot_type='logical' AND plugin='pgoutput' AND NOT temporary
      AND NOT two_phase AND NOT failover AND NOT synced AND active=(active_pid IS NOT NULL)
"""


def _slot_state(run):
    value = json.loads(run.sql(SLOT_STATE))
    if (type(value) is not dict or set(value) !=
            {'inactive', 'since', 'reason', 'status', 'confirmed', 'insert'}):
        raise AssertionError('source slot identity disappeared or changed shape')
    return value


def _invalidate(run, base, state, proof, equal, reason):
    gap = base.commit(run.sql, DISCONTINUITY)
    status = _slot_state(run)
    proof.require(status['inactive'] and status['since'], 'source predecessor is not inactive')
    equal(status['reason'], None)
    equal(status['confirmed'], state['cut'])
    proof.require(type(gap) is int and gap > state['cut'], 'source gap transaction was not committed')
    proof.record('ms140_lineage_before_loss', boundary=boundary(state), gap_commit=gap,
                 confirmed=status['confirmed'], inactive_since=status['since'])

    idle = reason == 'idle_timeout'
    setting, value, default = (('idle_replication_slot_timeout', '1s', '0') if idle
                               else ('max_slot_wal_keep_size', '1MB', '64MB'))
    run.sql(f"ALTER SYSTEM SET {setting} = '{value}'")
    equal(run.sql('SELECT pg_reload_conf()'), 't')
    equal(run.sql('SHOW ' + setting), value)
    try:
        if not idle:
            equal(run.sql('SHOW wal_segment_size'), '16MB')
            for _ in range(2):
                run.sql("SELECT pg_logical_emit_message(false,'fixture','x'),pg_switch_wal()")
        for attempt in range(6 if idle else 3):
            started = time.monotonic_ns()
            run.sql('CHECKPOINT')
            invalidated = _slot_state(run)
            proof.record('ms140_lineage_checkpoint', attempt=attempt + 1,
                         elapsed_ns=time.monotonic_ns() - started, reason=invalidated['reason'],
                         confirmed=invalidated['confirmed'], insert=invalidated['insert'])
            proof.require(invalidated['inactive'], 'replication slot became active during expiry')
            proof.require(0 <= invalidated['insert'] - status['insert'] <= 34 << 20,
                          'source fault WAL exceeded the existing bounded case')
            if invalidated['reason'] is not None:
                break
            if attempt < 5:
                time.sleep(1)
        proof.require(invalidated['reason'] == reason, f'{reason} fault was not observed')
        if not idle:
            equal(invalidated['status'], 'lost')
        proof.require(invalidated['confirmed'] in (None, state['cut']), 'feedback crossed loss')
        proof.record('ms140_lineage_fault_hit', reason=reason, boundary=boundary(state),
                     confirmed=invalidated['confirmed'], gap_commit=gap, inactive=True)
    finally:
        run.sql('ALTER SYSTEM RESET ' + setting)
        equal(run.sql('SELECT pg_reload_conf()'), 't')
        equal(run.sql('SHOW ' + setting), default)
    run.reason = reason
    return gap, invalidated['confirmed']


def _active_installation(run, base, proof, subscription_type):
    from native_ms130_oracle import snapshot, verify_view

    sub = subscription_type(0, run.ms140_credentials[0], proof.record)
    with run.process('init', fault='manual', kill=True) as (ask, _):
        ready = ask()
        state = run.snapshot()
        base.equal(ready, {'ready': state['cut']})
        run.observe(ask, state)
        proof.require(bool(sales(state)), 'independent sales snapshot is empty')
        for command, expected in ((f"build 1 0 {state['cut']}", 'pending'),
                                  ('verify 1', 'verified'),
                                  (f"activate 1 {state['cut']}", 'active')):
            base.equal(ask(command)['status'], expected)
        old_bag = snapshot(run.sql, 1)
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=state['cut'],
                    sequence=state['sequence'], bag=old_bag)
        base.equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
        sub.register(ask)
        sub.unit(ask, state, snapshot=True)
        old_cursor = sub.token
        sub.ack(ask)
    if type(old_cursor) is not str or not old_cursor:
        raise AssertionError('missing acknowledged cursor')
    identity = {'installation': run.bucket.name, 'source': state['source'],
                'slot': run.slot, 'boundary': boundary(state), 'generation': sub.generation}
    # Return the cursor and its exact installation identity in memory only. Never trace tokens.
    return state, sub, old_cursor, identity, old_bag


def exercise(run, base, proof, case, subscription_type):
    """Invalidate the idle source with a disconnected app and inspect its certified old head."""
    if case not in CASES:
        raise ValueError(f'unknown MS-140 lineage case: {case}')
    if run.count != 5 or getattr(run, 'ms140_target', None) != 'sales' or run.ms140_direct:
        raise ValueError('lineage case requires the five-result CDC sales fixture')

    equal, require, record = base.equal, proof.require, proof.record
    initial, sub, old_cursor, identity, old_bag = _active_installation(run, base, proof, subscription_type)
    gap, confirmed = _invalidate(run, base, initial, proof, equal, case)

    # The owner starts only after PostgreSQL has recorded the loss. The exact Rust
    # wrapper includes the last durable cut in the error delivered to the caller.
    reason = f'replication slot invalid: {case} (last committed cut {initial["cut"]})'
    equal(_slot_state(run)['confirmed'], confirmed)
    run.reject(reason)
    run.drain()
    _, low = proof.drain_process(run, expected_files=0, expected_continuation='Low',
                                 expected_ready_tail=896, allow_prior_expiring=True)
    require(low['continuation'] == 'Low' and low['ready_tail'] == 709,
            'Low/896 sentinel drain did not reach Low/709')
    time.sleep(1.2)

    lost = _slot_state(run)
    require(lost['reason'] == case and lost['inactive'],
            'source loss changed before post-exclusion inspection')
    equal(lost['confirmed'], confirmed)
    started = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    elapsed = time.monotonic_ns() - started
    require(elapsed <= 20_000_000_000, 'lineage inspection exceeded 20 seconds')
    run.drain()

    lifecycle = observed.pop('lifecycle')
    view = observed.pop('view')
    equal(lifecycle['status'], 'active')
    from native_ms130_oracle import verify_view
    verify_view(view, query=1, generation=1, plan='scan', cut=initial['cut'],
                sequence=initial['sequence'], bag=old_bag)
    epoch = proof.verify_inspection(observed, initial, run.count)
    record('ms140_lineage_old_head', boundary=boundary(initial), gap_commit=gap,
           owner_excluded=True, elapsed_ns=elapsed, epoch=epoch, source_error=reason,
           confirmed=lost['confirmed'], pre_loss_subscriber_generation=sub.generation,
           pre_loss_acknowledged_boundary=boundary(initial))
    return {'old_cursor': old_cursor, 'identity': identity, 'images': proof.images(run.sql),
            'case': case}


def successor(run, base, proof, prior, subscription_type):
    # Explicit new installation after teardown. Never extend or rewrite the old stream.
    old = prior['identity']
    proof.require(old['installation'] != run.bucket.name, 'reused installation')
    base.commit(run.sql, DISCONTINUITY)
    base.equal(proof.images(run.sql), prior['images'])
    with run.process('init', fault='manual') as (ask, _):
        ready = ask()
        state = run.snapshot()
        base.equal(ready, {'ready': state['cut']})
        run.observe(ask, state)
        base.equal(state['lineage']['images'], prior['images'])
        proof.require(state['source'].split(':')[2] != old['source'].split(':')[2],
                      'source system identifier did not change')
        base.equal(ask('grant 0 1 1'), {'status':'granted','revision':1})
        sub = subscription_type(0, run.ms140_credentials[0], proof.record)
        sub.register(ask)
        sub.unit(ask, state, snapshot=True)
        sub.ack(ask)
        base.equal(sub.generation, old['generation'])
        base.equal(sub.pull(ask, prior['old_cursor']), {'error':'invalid cursor'})
        base.equal(sub.pull(ask, sub.token), {'status':'current'})
        following = run.change(state, 'UPDATE orders SET amount=27 WHERE order_id=102;', [('O',102)])
        run.observe(ask, following)
        proof.require(sales(following) != sales(state), 'non-distinguishing change')
        sub.unit(ask, following)
        sub.ack(ask)
        base.equal(sub.mutate(ask, 'cancel'), {'status':'cancelled'})
        proof.record('ms140_lineage_rebootstrap', reason=prior['case'], old_cursor_refused=True,
                     same_images=True, initial=boundary(state), following=boundary(following))


def schedule(subscription_type):
    cases = []
    for reason in CASES:
        saved = {}
        def lose(run, base, proof, reason=reason, saved=saved):
            saved.update(exercise(run, base, proof, reason, subscription_type))
        cases.extend([(reason, lose, ()), (reason + '-new-source', successor, (saved, subscription_type))])
    return cases
