"""Bounded MS-140 source-discontinuity and stale-head schedule."""
import json
import os
import stat
import time

from native_silo import Store

from native_ms130_oracle import snapshot, verify_view
from native_ms140_oracle import boundary, sales

CASES = ('idle_timeout', 'wal_removed')
UNACKNOWLEDGED = 'UPDATE orders SET amount=25 WHERE order_id=102;'
DISCONTINUITY = 'UPDATE orders SET amount=26 WHERE order_id=102;'

SLOT_STATE = """
    SELECT json_build_object('name',slot_name,'database',database,'plugin',plugin,
        'slot_type',slot_type,'temporary',temporary,'two_phase',two_phase,'failover',failover,
        'synced',synced,'active',active,'active_pid',active_pid,
        'inactive',NOT active AND active_pid IS NULL,'since',inactive_since,
        'reason',invalidation_reason,'status',wal_status,
        'confirmed',confirmed_flush_lsn-'0/0','insert',pg_current_wal_insert_lsn()-'0/0')
    FROM pg_replication_slots WHERE slot_name='wfslot' AND database=current_database()
      AND slot_type='logical' AND plugin='pgoutput' AND NOT temporary
      AND NOT two_phase AND NOT failover AND NOT synced AND active=(active_pid IS NOT NULL)
"""


def _slot_state(run):
    value = json.loads(run.sql(SLOT_STATE))
    fields = {'name', 'database', 'plugin', 'slot_type', 'temporary', 'two_phase',
              'failover', 'synced', 'active', 'active_pid', 'inactive', 'since',
              'reason', 'status', 'confirmed', 'insert'}
    if type(value) is not dict or set(value) != fields:
        raise AssertionError('source slot identity disappeared or changed shape')
    return value


def _system_identity(run):
    return run.sql("SELECT system_identifier::text || ':' || timeline_id::text "
                   "FROM pg_control_system(),pg_control_checkpoint()")


def _key_identity(path):
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
            or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600 or info.st_size != 32):
        raise AssertionError('MS-140 key custody lost')
    return info.st_dev, info.st_ino, info.st_size, stat.S_IMODE(info.st_mode)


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
    sub = subscription_type(0, run.ms140_credentials[0], proof.record)
    with run.process('init', fault='manual', kill=True) as (ask, _):
        ready = ask()
        initial = run.snapshot()
        base.equal(ready, {'ready': initial['cut']})
        run.observe(ask, initial)
        proof.require(bool(sales(initial)), 'independent sales snapshot is empty')
        for command, expected in ((f"build 1 0 {initial['cut']}", 'pending'),
                                  ('verify 1', 'verified'),
                                  (f"activate 1 {initial['cut']}", 'active')):
            base.equal(ask(command)['status'], expected)
        initial_bag = snapshot(run.sql, 1)
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=initial['cut'],
                    sequence=initial['sequence'], bag=initial_bag)
        base.equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
        sub.register(ask)
        sub.unit(ask, initial, snapshot=True)
        old_cursor = sub.token
        sub.ack(ask)
        pin_rows = [[*row] for row, weight in sorted(sales(initial).items()) for _ in range(weight)]
        pin = {'status': 'protected', 'id': 1, 'cut': initial['cut'], 'rows': pin_rows}
        base.equal(ask('protect 1'), pin)
        base.equal(ask('protected 1'), pin)

        head = run.change(initial, UNACKNOWLEDGED, [('O', 102)])
        proof.require(sales(head) != sales(initial), 'unacknowledged envelope is not distinguishing')
        run.observe(ask, head)
        head_bag = snapshot(run.sql, 1)
        proof.require(head_bag != initial_bag, 'unacknowledged SQL query did not change')
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=head['cut'],
                    sequence=head['sequence'], bag=head_bag)
        sub.unit(ask, head)
    if sub.client.boundary != boundary(head) or sub.client.pending is not None:
        raise AssertionError('distinguishing envelope was not fully consumed')
    if type(sub.token) is not str or sub.token == old_cursor or sub.client.cursor != sub.token:
        raise AssertionError('missing unacknowledged delivery cursor')
    base.equal(run.slot_status()['confirmed'], head['cut'])
    identity = {'installation': run.bucket.name, 'source': head['source'],
                'slot': run.slot, 'boundary': boundary(head), 'generation': sub.generation}
    proof.record('ms140_lineage_pending_envelope', acknowledged=boundary(initial),
                 pending=boundary(head), changed_sql_rows=len(head_bag))
    return initial, head, sub, old_cursor, identity, head_bag


def _verify_protection(base, lifecycle, pin_cut, cuts, acknowledged):
    expected = {'pin_cut': pin_cut, 'cuts': cuts, 'acknowledged': acknowledged}
    base.equal(lifecycle.get('protection'), expected)


def _dispose_fixture_slot(run, base, proof, reason, confirmed, system_identity):
    proof.require(run.last_drain_reconciled, 'slot disposal preceded owner exclusion')
    base.equal(run.sql("SELECT slot_name FROM pg_replication_slots ORDER BY slot_name"), 'wfslot')
    slot = _slot_state(run)
    base.equal([slot['name'], slot['database'], slot['plugin'], slot['slot_type']],
               ['wfslot', run.sql('SELECT current_database()'), 'pgoutput', 'logical'])
    base.equal([slot['temporary'], slot['two_phase'], slot['failover'], slot['synced'],
                slot['active'], slot['active_pid'], slot['inactive']],
               [False, False, False, False, False, None, True])
    proof.require(bool(slot['since']), 'invalidated slot has no inactivity witness')
    base.equal(slot['reason'], reason)
    base.equal(slot['confirmed'], confirmed)
    if reason == 'wal_removed':
        base.equal(slot['status'], 'lost')
    base.equal(_system_identity(run), system_identity)
    # Only this witnessed, inactive fixture slot is retired; the product owner never drops it.
    run.sql("SELECT pg_drop_replication_slot('wfslot')")
    base.equal(run.sql('SELECT slot_name FROM pg_replication_slots ORDER BY slot_name'), '')
    base.equal(_system_identity(run), system_identity)
    proof.record('ms140_lineage_fixture_slot_disposed', scope='isolated-fixture-teardown',
                 slot='wfslot', reason=reason, confirmed=confirmed,
                 system_identity=system_identity, owner_excluded=True,
                 inactive_since=slot['since'])


def _same_system_rebootstrap(run, base, proof, subscription_type, gap, gap_images,
                             old_cursor, old_generation, system_identity, old_key_path,
                             old_key_identity, old_inventory):
    old_bucket = run.bucket
    old_name = old_bucket.name
    new_key = old_key_path.with_name('key-successor')
    fd = os.open(new_key, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'wb') as key:
        key.write(os.urandom(32))
    new_key_identity = _key_identity(new_key)
    run.ms140_additional_key_files.append((new_key, new_key_identity[:2]))
    close_summary = {}
    rebootstrap_event = {}
    success = False
    old_fields = {'bucket': run.bucket, 'previous': run.previous,
                  'expected_failed_deletes': run.expected_failed_deletes,
                  'slot': run.slot, 'reason': run.reason, 'request': run.request,
                  'key': run.ms140_key, 'key_identity': run.ms140_key_identity}
    store = Store(old_bucket.upstream, old_bucket.attestation)
    try:
        with store.bucket(predecessor=old_bucket) as successor_bucket:
            run.ms140_successor_bucket = successor_bucket
            run.ms140_successor_closed = False
            opening = successor_bucket.inventory()
            proof.record('ms140_store_open', installation='successor',
                         store=successor_bucket.name, predecessor=old_name,
                         inventory=opening, stats=successor_bucket.stats())
            base.equal(opening, {})
            if successor_bucket.name == old_name:
                raise AssertionError('rebootstrap reused the predecessor bucket')
            proof.require(successor_bucket.request_budget is old_bucket.request_budget,
                          'store split did not share the request ledger')
            base.equal([successor_bucket.prior_count, successor_bucket.prior_bytes],
                       [len(old_inventory), sum(old_inventory.values())])
            base.equal(successor_bucket.deadline, run.deadline)
            successor_bucket.trace_mutations = True
            cursor = [0]

            def close_successor(inventory, stats):
                mutation_slice = successor_bucket.mutation_events[cursor[0]:]
                budget = successor_bucket.request_budget.stats()
                proof.require(not successor_bucket.mutation_truncated,
                              'successor mutation inventory truncated')
                proof.require(successor_bucket.prior_count + stats['peak_count'] < 768
                              and successor_bucket.prior_bytes + stats['peak_bytes'] < 48 << 20
                              and successor_bucket.prior_count + len(inventory) < 768
                              and successor_bucket.prior_bytes + sum(inventory.values()) < 48 << 20,
                              'combined old/new store physical bound')
                proof.require(budget['total'] <= 8192 and budget['product'] <= 8072
                              and budget['control'] <= 120 and budget['cleanup'] <= 32
                              and budget['control'] - budget['cleanup'] <= 88,
                              'shared old/new request budget')
                proof.require(_key_identity(new_key) == new_key_identity,
                              'successor key changed before store shutdown')
                close_summary.update(inventory=dict(inventory), stats=stats,
                                     request_budget=budget, mutations=len(mutation_slice))
                proof.record('ms140_store_close', installation='successor',
                             store=successor_bucket.name, inventory=dict(inventory), stats=stats,
                             marker_puts=successor_bucket.marker_puts,
                             mutations=mutation_slice, truncated=successor_bucket.mutation_truncated,
                             request_budget=budget,
                             mutation_cursor={'start': cursor[0],
                                              'end': cursor[0] + len(mutation_slice)},
                             prior_count=successor_bucket.prior_count,
                             prior_bytes=successor_bucket.prior_bytes)
                cursor[0] += len(mutation_slice)

            successor_bucket.stop_observer = close_successor
            successor_bucket.set_deadline(run.deadline)
            run.bucket = successor_bucket
            run.previous = successor_bucket.stats()
            run.expected_failed_deletes = 0
            run.slot = 'wfslot'
            run.reason = 'missing'
            run.request = None
            run.ms140_key = new_key
            run.ms140_key_identity = new_key_identity[:2]
            fresh_sub = subscription_type(0, run.ms140_credentials[0], proof.record)
            with run.process('init', fault='manual') as (ask, _):
                ready = ask()
                state = run.snapshot()
                base.equal(ready, {'ready': state['cut']})
                base.equal(run.sql('SELECT slot_name FROM pg_replication_slots ORDER BY slot_name'),
                           'wfslot')
                slot = _slot_state(run)
                base.equal([slot['name'], slot['database'], slot['plugin'], slot['slot_type']],
                           ['wfslot', run.sql('SELECT current_database()'), 'pgoutput', 'logical'])
                base.equal(slot['reason'], None)
                proof.require(state['sequence'] == 1 and state['cut'] >= gap
                              and state['lineage'].get('gap') is None,
                              'fresh install did not start at the current PostgreSQL head')
                base.equal(state['source'].split(':')[2:4], system_identity.split(':'))
                base.equal(state['lineage']['images'], gap_images)
                run.observe(ask, state)
                seed_bag = snapshot(run.sql, 1)
                for command, expected in ((f"build 1 0 {state['cut']}", 'pending'),
                                          ('verify 1', 'verified'),
                                          (f"activate 1 {state['cut']}", 'active')):
                    base.equal(ask(command)['status'], expected)
                verify_view(ask('view'), query=1, generation=1, plan='scan', cut=state['cut'],
                            sequence=state['sequence'], bag=seed_bag)
                base.equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
                fresh_sub.register(ask)
                fresh_sub.unit(ask, state, snapshot=True)
                fresh_sub.ack(ask)
                pin_rows = [[*row] for row, weight in sorted(sales(state).items()) for _ in range(weight)]
                pin = {'status': 'protected', 'id': 1, 'cut': state['cut'], 'rows': pin_rows}
                base.equal(ask('protect 1'), pin)
                base.equal(ask('protected 1'), pin)
                base.equal(fresh_sub.generation, old_generation)
                base.equal(fresh_sub.pull(ask, old_cursor), {'error': 'invalid cursor'})
                base.equal(fresh_sub.pull(ask, fresh_sub.token), {'status': 'current'})
                following = run.change(state, 'UPDATE orders SET amount=27 WHERE order_id=102;', [('O', 102)])
                run.observe(ask, following)
                proof.require(sales(following) != sales(state), 'successor tail is not distinguishing')
                following_bag = snapshot(run.sql, 1)
                proof.require(following_bag != seed_bag, 'successor SQL query did not change')
                verify_view(ask('view'), query=1, generation=1, plan='scan', cut=following['cut'],
                            sequence=following['sequence'], bag=following_bag)
                fresh_sub.unit(ask, following)
                fresh_sub.ack(ask)
            if fresh_sub.client.boundary != boundary(following) or fresh_sub.client.pending is not None:
                raise AssertionError('same-system successor did not acknowledge its tail')

            inspect_started = time.monotonic_ns()
            with run.worker('inspect-stale') as child:
                observed = json.loads(base.line(child.stdout))
                base.equal(child.wait(timeout=20), 0)
                base.equal(child.stdout.read(1), '')
            inspect_elapsed = time.monotonic_ns() - inspect_started
            proof.require(0 <= inspect_elapsed <= 20_000_000_000,
                          'same-system inspection exceeded 20 seconds')
            run.drain()
            lifecycle = observed.pop('lifecycle')
            view = observed.pop('view')
            base.equal(lifecycle['status'], 'active')
            _verify_protection(base, lifecycle, state['cut'], [following['cut']],
                               [following['cut'], None, None])
            verify_view(view, query=1, generation=1, plan='scan', cut=following['cut'],
                        sequence=following['sequence'], bag=following_bag)
            proof.verify_inspection(observed, following, run.count)
            base.equal(_system_identity(run), system_identity)
            proof.require(_key_identity(old_key_path) == old_key_identity,
                          'predecessor key changed during successor bootstrap')
            rebootstrap_event.update(
                same_postgres_system=True,
                system_identity=system_identity,
                slot_recreated='wfslot',
                gap_commit=gap,
                gap_commit_in_seed=gap <= state['cut'],
                initial=boundary(state),
                following=boundary(following),
                old_cursor_refused=True,
                sql_query=1,
                sql_seed_rows=len(seed_bag),
                sql_following_rows=len(following_bag),
                inspect_elapsed_ns=inspect_elapsed,
                protection=lifecycle['protection'],
                old_store=old_name,
                new_store=successor_bucket.name,
                old_key_survived=True,
                new_key_survived_through_close=True,
            )
        success = True
        run.ms140_successor_closed = 'inventory' in close_summary
    finally:
        run.bucket = old_fields['bucket']
        run.previous = old_fields['previous']
        run.expected_failed_deletes = old_fields['expected_failed_deletes']
        run.slot = old_fields['slot']
        run.reason = old_fields['reason']
        run.request = old_fields['request']
        run.ms140_key = old_fields['key']
        run.ms140_key_identity = old_fields['key_identity']
    if not success or 'inventory' not in close_summary:
        raise AssertionError('successor store did not close with an inventory witness')
    base.equal(old_bucket.inventory_snapshot(), old_inventory)
    proof.require(_key_identity(old_key_path) == old_key_identity,
                  'predecessor key did not survive rebootstrap')
    proof.record('ms140_lineage_rebootstrap', mode='same-postgres-new-store', **rebootstrap_event)


def exercise(run, base, proof, case, subscription_type):
    """Witness loss with an unacknowledged envelope, then rebootstrap the same PG cluster."""
    if case not in CASES:
        raise ValueError(f'unknown MS-140 lineage case: {case}')
    if run.count != 5 or getattr(run, 'ms140_target', None) != 'sales' or run.ms140_direct:
        raise ValueError('lineage case requires the five-result CDC sales fixture')

    equal, require, record = base.equal, proof.require, proof.record
    system_identity = _system_identity(run)
    initial, head, sub, old_cursor, identity, old_head_bag = (
        _active_installation(run, base, proof, subscription_type))
    gap, confirmed = _invalidate(run, base, head, proof, equal, case)

    reason = f'replication slot invalid: {case} (last committed cut {head["cut"]})'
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
    _verify_protection(base, lifecycle, initial['cut'],
                       [initial['cut'], head['cut']], [initial['cut'], None, None])
    verify_view(view, query=1, generation=1, plan='scan', cut=head['cut'],
                sequence=head['sequence'], bag=old_head_bag)
    epoch = proof.verify_inspection(observed, head, run.count)
    old_key_path = run.ms140_key
    old_key_identity = _key_identity(old_key_path)
    old_bucket = run.bucket
    old_inventory = old_bucket.inventory()
    base.equal(old_inventory, old_bucket.inventory_snapshot())
    require(bool(old_inventory), 'predecessor installation has no protected objects')
    prior_images = proof.images(run.sql)
    record('ms140_lineage_old_head', boundary=boundary(head), gap_commit=gap,
           owner_excluded=True, elapsed_ns=elapsed, epoch=epoch, source_error=reason,
           confirmed=lost['confirmed'], pre_loss_subscriber_generation=sub.generation,
           pre_loss_acknowledged_boundary=boundary(initial),
           unacknowledged_boundary=boundary(head), protection=lifecycle['protection'],
           old_store=old_bucket.name, old_inventory=old_inventory,
           old_key_survived=True)
    identity['boundary'] = boundary(head)

    _dispose_fixture_slot(run, base, proof, case, confirmed, system_identity)
    _same_system_rebootstrap(run, base, proof, subscription_type, gap, prior_images,
                             old_cursor, sub.generation, system_identity, old_key_path,
                             old_key_identity, old_inventory)
    return {'old_cursor': old_cursor, 'identity': identity, 'images': prior_images,
            'case': case, 'gap_commit': gap, 'system_identity': system_identity}


def successor(run, base, proof, prior, subscription_type):
    # Keep the original foreign-system negative as a separate fresh fixture.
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
        bag = snapshot(run.sql, 1)
        for command, expected in ((f"build 1 0 {state['cut']}", 'pending'),
                                  ('verify 1', 'verified'),
                                  (f"activate 1 {state['cut']}", 'active')):
            base.equal(ask(command)['status'], expected)
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=state['cut'],
                    sequence=state['sequence'], bag=bag)
        base.equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
        sub = subscription_type(0, run.ms140_credentials[0], proof.record)
        sub.register(ask)
        sub.unit(ask, state, snapshot=True)
        sub.ack(ask)
        pin_rows = [[*row] for row, weight in sorted(sales(state).items()) for _ in range(weight)]
        pin = {'status': 'protected', 'id': 1, 'cut': state['cut'], 'rows': pin_rows}
        base.equal(ask('protect 1'), pin)
        base.equal(ask('protected 1'), pin)
        base.equal(sub.generation, old['generation'])
        base.equal(sub.pull(ask, prior['old_cursor']), {'error': 'invalid cursor'})
        base.equal(sub.pull(ask, sub.token), {'status': 'current'})
        following = run.change(state, 'UPDATE orders SET amount=27 WHERE order_id=102;', [('O', 102)])
        run.observe(ask, following)
        proof.require(sales(following) != sales(state), 'non-distinguishing change')
        following_bag = snapshot(run.sql, 1)
        proof.require(following_bag != bag, 'foreign successor SQL query did not change')
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=following['cut'],
                    sequence=following['sequence'], bag=following_bag)
        sub.unit(ask, following)
        sub.ack(ask)
    inspect_started = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        base.equal(child.wait(timeout=20), 0)
        base.equal(child.stdout.read(1), '')
    inspect_elapsed = time.monotonic_ns() - inspect_started
    proof.require(0 <= inspect_elapsed <= 20_000_000_000,
                  'foreign-system inspection exceeded 20 seconds')
    run.drain()
    lifecycle = observed.pop('lifecycle')
    view = observed.pop('view')
    base.equal(lifecycle['status'], 'active')
    _verify_protection(base, lifecycle, state['cut'], [following['cut']],
                       [following['cut'], None, None])
    verify_view(view, query=1, generation=1, plan='scan', cut=following['cut'],
                sequence=following['sequence'], bag=following_bag)
    proof.verify_inspection(observed, following, run.count)
    proof.record('ms140_lineage_rebootstrap', mode='foreign-postgres',
                 reason=prior['case'], same_postgres_system=False, old_cursor_refused=True,
                 same_images=True,
                 initial=boundary(state), following=boundary(following),
                 gap_commit_in_seed=True, sql_query=1, inspect_elapsed_ns=inspect_elapsed,
                 protection=lifecycle['protection'])

def schedule(subscription_type):
    cases = []
    for reason in CASES:
        saved = {}
        def lose(run, base, proof, reason=reason, saved=saved):
            saved.update(exercise(run, base, proof, reason, subscription_type))
        cases.extend([(reason, lose, ()), (reason + '-new-source', successor, (saved, subscription_type))])
    return cases
