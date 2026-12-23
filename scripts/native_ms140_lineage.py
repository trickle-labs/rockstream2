"""Bounded MS-140 source-discontinuity and stale-head schedule."""
import json
import time

from native_ms140_oracle import boundary, sales

CASES = ('idle-timeout-stale-head',)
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


def _idle_timeout(run, base, state, proof, equal):
    gap = base.commit(run.sql, DISCONTINUITY)
    status = _slot_state(run)
    proof.require(status['inactive'] and status['since'], 'source predecessor is not inactive')
    equal(status['reason'], None)
    equal(status['confirmed'], state['cut'])
    proof.require(type(gap) is int and gap > state['cut'], 'source gap transaction was not committed')
    proof.record('ms140_lineage_before_loss', boundary=boundary(state), gap_commit=gap,
                 confirmed=status['confirmed'], inactive_since=status['since'])

    run.sql("ALTER SYSTEM SET idle_replication_slot_timeout = '1s'")
    equal(run.sql('SELECT pg_reload_conf()'), 't')
    equal(run.sql('SHOW idle_replication_slot_timeout'), '1s')
    try:
        invalidated = None
        for attempt in range(6):
            started = time.monotonic_ns()
            run.sql('CHECKPOINT')
            invalidated = _slot_state(run)
            proof.record('ms140_lineage_checkpoint', attempt=attempt + 1,
                         elapsed_ns=time.monotonic_ns() - started, reason=invalidated['reason'],
                         confirmed=invalidated['confirmed'], insert=invalidated['insert'])
            proof.require(invalidated['inactive'], 'replication slot became active during expiry')
            if invalidated['reason'] == 'idle_timeout':
                break
            if attempt < 5:
                time.sleep(1)
        proof.require(invalidated['reason'] == 'idle_timeout', 'idle_timeout fault was not observed')
        equal(invalidated['confirmed'], state['cut'])
        proof.require(invalidated['insert'] >= status['insert']
                      and invalidated['insert'] - status['insert'] <= 34 << 20,
                      'source fault WAL exceeded the existing bounded case')
        proof.record('ms140_lineage_fault_hit', reason='idle_timeout', boundary=boundary(state),
                     confirmed=invalidated['confirmed'], gap_commit=gap, inactive=True)
    finally:
        run.sql('ALTER SYSTEM RESET idle_replication_slot_timeout')
        equal(run.sql('SELECT pg_reload_conf()'), 't')
        equal(run.sql('SHOW idle_replication_slot_timeout'), '0')
    run.reason = 'idle_timeout'
    return gap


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
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=state['cut'],
                    sequence=state['sequence'], bag=snapshot(run.sql, 1))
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
    return state, sub, old_cursor, identity


def exercise(run, base, proof, case, subscription_type):
    """Invalidate the idle source with a disconnected app and inspect its certified old head."""
    if case not in CASES:
        raise ValueError(f'unknown MS-140 lineage case: {case}')
    if run.count != 5 or getattr(run, 'ms140_target', None) != 'sales' or run.ms140_direct:
        raise ValueError('lineage case requires the five-result CDC sales fixture')

    equal, require, record = base.equal, proof.require, proof.record
    initial, sub, old_cursor, identity = _active_installation(run, base, proof, subscription_type)
    gap = _idle_timeout(run, base, initial, proof, equal)

    # The owner starts only after PostgreSQL has recorded idle_timeout. The exact Rust
    # wrapper includes the last durable cut in the error delivered to the caller.
    reason = f'replication slot invalid: idle_timeout (last committed cut {initial["cut"]})'
    run.reject(reason)
    run.drain()
    _, low = proof.drain_process(run, expected_files=0, expected_continuation='Low',
                                 expected_ready_tail=896, allow_prior_expiring=True)
    require(low['continuation'] == 'Low' and low['ready_tail'] == 709,
            'Low/896 sentinel drain did not reach Low/709')
    time.sleep(1.2)

    lost = _slot_state(run)
    require(lost['reason'] == 'idle_timeout' and lost['inactive'],
            'source loss changed before post-exclusion inspection')
    equal(lost['confirmed'], initial['cut'])
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    run.drain()

    lifecycle = observed.pop('lifecycle')
    view = observed.pop('view')
    equal(lifecycle['status'], 'active')
    from native_ms130_oracle import snapshot, verify_view
    verify_view(view, query=1, generation=1, plan='scan', cut=initial['cut'],
                sequence=initial['sequence'], bag=snapshot(run.sql, 1))
    epoch = proof.verify_inspection(observed, initial, run.count)
    record('ms140_lineage_old_head', boundary=boundary(initial), gap_commit=gap,
           owner_excluded=True, epoch=epoch, source_error=reason,
           confirmed=lost['confirmed'], subscriber_generation=sub.generation,
           acknowledged_boundary=boundary(initial))
    return {'old_cursor': old_cursor, 'identity': identity}
