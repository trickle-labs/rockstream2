"""Bounded MS-140 lifecycle and delivery transition exercises."""
import json
import tempfile
import time
from pathlib import Path

from native_ms140_combined import W1_SQL, ViewSubscription, _view
from native_ms140_oracle import boundary, sales

CASES = ('replacement-drop', 'cancel-cold', 'auto-progress', 'lag-grace', 'verified-cold')


def _control(ask, command, status, require):
    value = ask(command)
    require(type(value) is dict and value.get('status') == status,
            f'{command.split()[0]} expected {status}: {value!r}')
    return value


def _check_view(ask, state, generation, plan, equal):
    bag = sales(state)
    _view(ask, state, bag, generation, plan)
    return bag


def _pin(run, ask, state, equal):
    expected = {'status': 'protected', 'id': 1, 'cut': state['cut'],
                'logical': 1, 'physical': 1, 'sequence': state['sequence'],
                'xid': state['lineage']['receipt'][1], 'mapping': 1,
                'rows': [[*row, weight] for row, weight in sorted(sales(state).items())]}
    equal(ask('protect 1'), expected)
    return expected


def _subscription(run, ask, proof, state, directory, *, slot=0,
                  snapshot=True, acknowledge=True):
    client_dir = Path(directory) / f'slot-{slot}'
    client_dir.mkdir(mode=0o700)
    client = ViewSubscription(slot, run.ms140_credentials[slot], str(client_dir), proof.record)
    proof.require(ask(f'grant {slot} 1 1') == {'status': 'granted', 'revision': 1},
                  f'subscription slot {slot} grant failed')
    client.register(ask)
    if snapshot:
        client.unit(ask, state, sales(state), snapshot=True)
        if acknowledge:
            client.ack(ask)
    return client


def _inspect(run, base, proof, state):
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        base.equal(child.wait(timeout=20), 0)
        base.equal(child.stdout.read(1), '')
    run.drain()
    view, lifecycle = observed.pop('view'), observed.pop('lifecycle')
    proof.verify_inspection(observed, state, run.count)
    proof.record('ms140_transition_inspection', phase=lifecycle.get('status'),
                 operation=lifecycle.get('operation'), reason=lifecycle.get('reason'))
    proof.drain_process(run, expected_files=0, expected_continuation='Low',
                        expected_ready_tail=896, allow_prior_expiring=True)
    time.sleep(1.2)  # Let the prior writer's superseded objects reach minimum age.
    return view, lifecycle


def _prepare(run, ask, equal, require):
    ready = ask()
    state = run.snapshot()
    equal(ready, {'ready': state['cut']})
    run.observe(ask, state)
    _control(ask, f"build 1 0 {state['cut']}", 'pending', require)
    _control(ask, 'verify 1', 'verified', require)
    _control(ask, f"activate 1 {state['cut']}", 'active', require)
    _check_view(ask, state, 1, 'scan', equal)
    return state


def _settle(run, ask, state, equal, require, live=1):
    ask('maintain')
    time.sleep(2.3)
    ask('collect')
    stats = ask('stats')
    inventory = run.bucket.inventory()
    equal(stats['cut'], state['cut'])
    equal(stats['delivery_live'], live)
    equal((stats['objects'], stats['bytes']), (len(inventory), sum(inventory.values())))
    require(len(inventory) < 18 and sum(inventory.values()) < 13 * (1 << 20) // 4
            and stats['wal'] <= 56 and not run.bucket.active(),
            'insufficient admission margin for new build')
    return stats, inventory


def replacement_drop(run, base, proof):
    equal, require, record = base.equal, proof.require, proof.record
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'view', W1_SQL, False
    with tempfile.TemporaryDirectory(prefix='ms140-transitions-') as directory:
        client = None
        try:
            with run.process('init', fault='manual', kill=True) as (ask, _):
                state = _prepare(run, ask, equal, require)
                pin = _pin(run, ask, state, equal)
                client = _subscription(run, ask, proof, state, directory)
                reuse_after = time.monotonic() + 5.1
                old_boundary = boundary(state)

                _control(ask, f"build 2 1 {state['cut']}", 'pending', require)
                _control(ask, 'verify 2', 'verified', require)
                _control(ask, f"activate 2 {state['cut']}", 'active', require)
                run.observe(ask, state)
                _check_view(ask, state, 2, 'indexed', equal)
                equal(ask('protected 1'), pin)

                changed = run.change(state,
                    'UPDATE orders SET amount=21 WHERE order_id=102;', [('O', 102)])
                run.observe(ask, changed)
                bag = _check_view(ask, changed, 2, 'indexed', equal)
                client.unit(ask, changed, bag)
                client.ack(ask)
                equal(ask('protected 1'), pin)

                _control(ask, f"drop 3 2 {changed['cut']}", 'dropped', require)
                equal(ask('view'), {'error': 'absent'})
                status = ask('status')
                require(status.get('status') == 'dropped' and status.get('operation') == 3,
                        'drop did not seal operation three')
                record('ms140_transition_drop', boundary=boundary(changed),
                       pin_boundary=old_boundary, subscriber_generation=client.generation,
                       dropped_generation=2)

            observed_view, lifecycle = _inspect(run, base, proof, changed)
            equal(observed_view, {'error': 'absent'})
            require(lifecycle.get('status') == 'dropped' and lifecycle.get('operation') == 3,
                    'cold inspection lost the selected drop')
            with run.process('resume', fault='manual') as (ask, _):
                equal(ask(), {'ready': changed['cut']})
                run.observe(ask, changed)
                equal(ask('protected 1'), pin)
                equal(client.pull(ask, client.token), {'status': 'end'})
                stats, inventory = _settle(run, ask, changed, equal, require)
                count = len(run.bucket.mutation_events)
                command = f"build 4 0 {changed['cut']}"
                equal(ask(command), {'status': 'rejected'})
                equal(len(run.bucket.mutation_events), count)
                equal(ask('status')['operation'], 3)
                equal(ask('status')['status'], 'dropped')
                old_cursor = client.token
                equal(client.call(ask, 'cancel', mutation=True), {'status': 'cancelled'})
                equal(ask('stats')['delivery_live'], 0)
                equal(ask('protected 1'), pin)
                _control(ask, command, 'pending', require)
                require(all(m['method'] == 'PUT' for m in run.bucket.mutation_events[count:]),
                        'reclamation confounded admission comparison')
                record('ms140_retirement_control', objects=len(inventory), wal=stats['wal'],
                       before=1, after=0, cut=changed['cut'])
                _control(ask, 'verify 4', 'verified', require)
                _control(ask, f"activate 4 {changed['cut']}", 'active', require)
                _check_view(ask, changed, 4, 'scan', equal)
                equal(ask('protected 1'), pin)

                client.close()
                Path(client.directory, 'application.sqlite3').unlink()
                time.sleep(max(0, reuse_after - time.monotonic()))
                client.register(ask)
                require(client.generation == 2, 'slot generation did not increase on recreation')
                denied = client.pull(ask, old_cursor)
                require(type(denied) is dict and 'error' in denied,
                        'old generation cursor survived re-registration')
                client.unit(ask, changed, sales(changed), snapshot=True)
                client.ack(ask)
                equal(ask('release 1'), {'status': 'released', 'id': 1})
                equal(client.call(ask, 'cancel', mutation=True), {'status': 'cancelled'})
                record('ms140_transition_recreated', boundary=boundary(changed),
                       generation=4, subscription_generation=client.generation,
                       stale_cursor_rejected=True, pin_released=True)
                record('ms140_transition_pin_observation', pin_id=pin['id'],
                       cut=pin['cut'], response_fields=sorted(pin),
                       generation_and_lineage_returned=True)
        finally:
            if client is not None:
                client.close()


def _automatic_verified(ask, operation, require):
    deadline = time.monotonic() + 20
    polls = 0
    while time.monotonic() < deadline:
        status = ask('status')
        polls += 1
        require(type(status) is dict and status.get('operation') == operation,
                f'operation {operation} disappeared during automatic progress: {status!r}')
        if status.get('status') == 'verified':
            return status, polls
        require(status.get('status') == 'pending',
                f'automatic build entered an unexpected state: {status!r}')
        time.sleep(0.01)
    raise AssertionError('automatic backfill/catchup did not verify within 20 seconds')


def auto_progress(run, base, proof):
    equal, require, record = base.equal, proof.require, proof.record
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'view', W1_SQL, False
    with tempfile.TemporaryDirectory(prefix='ms140-auto-progress-') as directory:
        clients = []
        try:
            # Fault must stay unset: online::tick suppresses automatic work whenever
            # ROCKSTREAM_NATIVE_FAULT exists, including the value "auto".
            with run.process('init') as (ask, _):
                state = _prepare(run, ask, equal, require)
                pin = _pin(run, ask, state, equal)
                clients = [
                    _subscription(run, ask, proof, state, directory, slot=0),
                    _subscription(run, ask, proof, state, directory, slot=1),
                ]
                _settle(run, ask, state, equal, require, live=2)
                _control(ask, f"build 2 1 {state['cut']}", 'pending', require)
                started = ask('status')
                require(started.get('operation') == 2
                        and started.get('status') in ('pending', 'verified'),
                        f'physical replacement attempt disappeared: {started!r}')
                record('ms140_transition_auto_started', operation=2, parent=1,
                       boundary=boundary(state), fault_unset=True, pin_id=pin['id'],
                       active_slots=[c.slot for c in clients], initial_status=started['status'])

                states = []
                current = state
                for amount in (21, 22):
                    next_state = run.change(
                        current,
                        f'UPDATE orders SET amount={amount} WHERE order_id=102;', [('O', 102)])
                    run.observe(ask, next_state)
                    _check_view(ask, next_state, 1, 'scan', equal)
                    states.append(next_state)
                    current = next_state
                require(ask('status').get('status') in ('pending', 'verified'),
                        'replacement status disappeared during source writes')
                auto, polls = _automatic_verified(ask, 2, require)
                record('ms140_transition_auto_verified', operation=2,
                       boundary=boundary(current), status=auto['status'],
                       automatic_polls=polls, manual_progress_commands=0)
                _control(ask, f"activate 2 {current['cut']}", 'active', require)
                _check_view(ask, current, 2, 'indexed', equal)
                equal(ask('protected 1'), pin)

                for next_state in states:
                    for client in clients:
                        client.unit(ask, next_state, sales(next_state))
                        client.ack(ask)
                # A new complete update after activation must use and verify the
                # selected indexed generation for both sibling subscribers.
                later = run.change(
                    current,
                    'UPDATE orders SET amount=23 WHERE order_id=102;', [('O', 102)])
                run.observe(ask, later)
                _check_view(ask, later, 2, 'indexed', equal)
                for client in clients:
                    client.unit(ask, later, sales(later))
                    client.ack(ask)
                equal(ask('protected 1'), pin)
                record('ms140_transition_auto_active', operation=2, generation=2,
                       boundary=boundary(current), plan='indexed')
                record('ms140_transition_auto_update', operation=2, generation=2,
                       boundary=boundary(later), slots=[c.slot for c in clients],
                       protected_pin=True, indexed_view_verified=True)
                equal(ask('release 1'), {'status': 'released', 'id': 1})
                for client in clients:
                    equal(client.call(ask, 'cancel', mutation=True), {'status': 'cancelled'})
        finally:
            for client in clients:
                client.close()


def _slot_status(ask, client):
    return ask(f'app {client.slot} {client.credential} {client.generation} 0 status')


def lag_grace(run, base, proof):
    equal, require, record = base.equal, proof.require, proof.record
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'view', W1_SQL, False
    with tempfile.TemporaryDirectory(prefix='ms140-lag-grace-') as directory:
        clients = []
        try:
            with run.process('init', fault='manual', kill=True) as (ask, _):
                initial = _prepare(run, ask, equal, require)
                snapshot = _subscription(run, ask, proof, initial, directory,
                                         slot=0, snapshot=True, acknowledge=False)
                disconnected = _subscription(run, ask, proof, initial, directory,
                                             slot=1, snapshot=False)
                grace = _subscription(run, ask, proof, initial, directory,
                                      slot=2, snapshot=True, acknowledge=True)
                clients = [snapshot, disconnected, grace]
                settled, inventory = _settle(run, ask, initial, equal, require, live=3)
                effective_objects = len(inventory) + 8
                require(effective_objects <= 26,
                        f'ordinary admission exceeds 26 effective objects: {effective_objects}')
                _control(ask, f"build 2 1 {initial['cut']}", 'pending', require)
                current = initial
                states = []
                for amount in (21, 22, 23):
                    next_state = run.change(
                        current,
                        f'UPDATE orders SET amount={amount} WHERE order_id=102;', [('O', 102)])
                    run.observe(ask, next_state)
                    _check_view(ask, next_state, 1, 'scan', equal)
                    states.append(next_state)
                    current = next_state
                    if amount == 21:
                        grace.unit(ask, next_state, sales(next_state))
                        grace_request = grace.request
                        pending = grace.call(ask, 'ack', grace.token, mutation=True)
                        require(pending == {'status': 'pending'},
                                f'A acknowledgement was not deferred: {pending!r}')
                        require(grace.request == grace_request,
                                'pending A acknowledgement advanced the client request')

                snapshot_request = snapshot.request
                pending_snapshot = snapshot.call(ask, 'ack', snapshot.token, mutation=True)
                require(pending_snapshot == {'status': 'pending'},
                        f'snapshot acknowledgement was not deferred: {pending_snapshot!r}')
                require(snapshot.request == snapshot_request,
                        'pending snapshot acknowledgement advanced the client request')
                require(grace.request == grace_request,
                        'pending A acknowledgement advanced its request before terminal resolution')
                pending_status = ask('status')
                require(pending_status.get('status') == 'pending'
                        and pending_status.get('operation') == 2,
                        f'backfill attempt was lost before D: {pending_status!r}')
                record('ms140_transition_lag_pending', operation=2, boundary=boundary(current),
                       slot=0, request=snapshot_request + 1, ack_status='pending',
                       snapshot_slot=0, snapshot_request=snapshot_request + 1,
                       snapshot_ack_status='pending', grace_slot=2,
                       grace_request=grace_request + 1, grace_ack_status='pending',
                       grace_ack_boundary=boundary(states[0]), disconnected_slot=1,
                       pending_operation=pending_status['status'])

                response_started = time.monotonic_ns()
                later = run.change(
                    current,
                    'UPDATE orders SET amount=24 WHERE order_id=102;', [('O', 102)])
                cancelled = None
                while time.monotonic_ns() - response_started <= 2_000_000_000:
                    candidate = ask('status')
                    if candidate.get('status') == 'cancelled':
                        cancelled = candidate
                        break
                    require(candidate.get('status') == 'pending'
                            and candidate.get('operation') == 2,
                            f'wrong lifecycle outcome while D waits: {candidate!r}')
                    time.sleep(0.005)
                require(cancelled is not None and cancelled.get('operation') == 2,
                        'queued D did not cancel the pending operation within the response deadline')
                stats = ask('stats')
                equal(stats['cut'], current['cut'])
                equal(cancelled.get('reason'), 'capacity')
                # Terminal resolution leaves the confirmed S and queued A positions
                # distinguishable from a status that merely says Tail.
                snapshot_at_resolution = _slot_status(ask, snapshot)
                grace_at_resolution = _slot_status(ask, grace)
                equal((snapshot_at_resolution.get('status'), snapshot_at_resolution.get('request'),
                       snapshot_at_resolution.get('last')),
                      ('Tail', snapshot_request + 1, initial['sequence']))
                equal((grace_at_resolution.get('status'), grace_at_resolution.get('request'),
                       grace_at_resolution.get('last')),
                      ('Tail', grace_request + 1, states[0]['sequence']))

                snapshot.ack(ask)
                snapshot_after_s = _slot_status(ask, snapshot)
                equal((snapshot_after_s['status'], snapshot_after_s['request'],
                       snapshot_after_s['last']), ('Tail', snapshot.request, initial['sequence']))
                snapshot.unit(ask, states[0], sales(states[0]))
                snapshot.ack(ask)
                grace.ack(ask)
                snapshot_after_a = _slot_status(ask, snapshot)
                grace_after_a = _slot_status(ask, grace)
                equal((snapshot_after_a['status'], snapshot_after_a['request'],
                       snapshot_after_a['last']), ('Tail', snapshot.request, states[0]['sequence']))
                equal((grace_after_a['status'], grace_after_a['request'],
                       grace_after_a['last']), ('Tail', grace.request, states[0]['sequence']))
                response_ms = (time.monotonic_ns() - response_started + 999_999) // 1_000_000
                require(response_ms <= 2000,
                        f'responsive subscriber exceeded the two-second window: {response_ms} ms')

                record('ms140_transition_lag_cancelled', operation=2,
                       status=cancelled['status'], reason=cancelled['reason'],
                       head_before_d=boundary(current), d_queued=boundary(later),
                       source_cut_held=stats['cut'], response_elapsed_ms=response_ms,
                       snapshot_status_before_retry=snapshot_at_resolution['status'],
                       snapshot_request_before_retry=snapshot_at_resolution['request'],
                       snapshot_last_before_retry=snapshot_at_resolution['last'],
                       grace_status_before_retry=grace_at_resolution['status'],
                       grace_request_before_retry=grace_at_resolution['request'],
                       grace_last_before_retry=grace_at_resolution['last'],
                       snapshot_request_after_s=snapshot_after_s['request'],
                       snapshot_last_after_s=snapshot_after_s['last'],
                       snapshot_request_after_a=snapshot_after_a['request'],
                       snapshot_last_after_a=snapshot_after_a['last'],
                       grace_request_after_a=grace_after_a['request'],
                       grace_last_after_a=grace_after_a['last'],
                       acknowledged_boundary=boundary(states[0]))

                run.observe(ask, later)
                _check_view(ask, later, 1, 'scan', equal)
                for next_state in states[1:] + [later]:
                    for client in (snapshot, grace):
                        client.unit(ask, next_state, sales(next_state))
                        client.ack(ask)
                slot0 = _slot_status(ask, snapshot)
                slot1 = _slot_status(ask, disconnected)
                slot2 = _slot_status(ask, grace)
                equal(slot0.get('status'), 'Tail')
                equal(slot0.get('last'), later['sequence'])
                equal(slot2.get('status'), 'Tail')
                equal(slot2.get('last'), later['sequence'])
                require(type(slot1) is dict and slot1.get('error') == 'RS_CURSOR_EXPIRED',
                        f'disconnected sibling did not expire independently: {slot1!r}')
                expired = disconnected.pull(ask, disconnected.token)
                require(type(expired) is dict and expired.get('error') == 'RS_CURSOR_EXPIRED',
                        f'disconnected slot pull did not report expiry: {expired!r}')
                record('ms140_transition_lag_result', operation=2,
                       boundary=boundary(later), slot0_status=slot0['status'],
                       slot0_request=slot0['request'], slot0_last=slot0['last'],
                       slot0_boundary=boundary(later), slot1_error=slot1['error'],
                       slot1_pull_error=expired['error'], slot2_status=slot2['status'],
                       slot2_request=slot2['request'], slot2_last=slot2['last'],
                       slot2_boundary=boundary(later), response_elapsed_ms=response_ms,
                       responsive_continued=True, only_disconnected_expired=True,
                       effective_objects=effective_objects, wal=settled['wal'])
                equal(snapshot.call(ask, 'cancel', mutation=True), {'status': 'cancelled'})
                equal(grace.call(ask, 'cancel', mutation=True), {'status': 'cancelled'})
                equal(ask('stats')['delivery_live'], 0)
        finally:
            for client in clients:
                client.close()


def cancel_cold(run, base, proof):
    equal, require, record = base.equal, proof.require, proof.record
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'view', W1_SQL, False
    with tempfile.TemporaryDirectory(prefix='ms140-cancel-cold-') as directory:
        client = None
        try:
            with run.process('init', fault='manual', kill=True) as (ask, _):
                initial = _prepare(run, ask, equal, require)
                client = _subscription(run, ask, proof, initial, directory)
                _settle(run, ask, initial, equal, require)
                _control(ask, f"build 2 1 {initial['cut']}", 'pending', require)
                step = ask('step 2')
                require(type(step) is dict and step.get('status') == 'pending',
                        f'backfill did not remain pending: {step!r}')

                current = run.change(initial,
                    'UPDATE orders SET amount=21 WHERE order_id=102;', [('O', 102)])
                run.observe(ask, current)
                bag = _check_view(ask, current, 1, 'scan', equal)
                client.unit(ask, current, bag)
                ack_request = client.request
                pending_ack = client.call(ask, 'ack', client.token, mutation=True)
                require(type(pending_ack) is dict and pending_ack.get('status') == 'pending',
                        f'acknowledgement was not deferred during backfill: {pending_ack!r}')
                # Pending has no durable request outcome; the shared client must preserve it.
                require(client.request == ack_request,
                        'pending acknowledgement advanced the client request')
                pending_status = ask('status')
                require(pending_status.get('status') == 'pending'
                        and pending_status.get('operation') == 2,
                        'backfill lost its durable pending state before interruption')
                record('ms140_transition_backfill_interrupted', boundary=boundary(current),
                       copied=step.get('copied'), applied=step.get('applied'),
                       pending_ack=True, healthy_subscriber=client.generation)

            # Startup collection has no deletion credit before minimum age.
            time.sleep(2.3)
            observed_view, lifecycle = _inspect(run, base, proof, current)
            _view(lambda command: observed_view, current, sales(current), 1, 'scan')
            require(lifecycle.get('status') == 'pending' and lifecycle.get('operation') == 2,
                    'cold inspection did not retain interrupted backfill')
            with run.process('resume', fault='manual') as (ask, _):
                equal(ask(), {'ready': current['cut']})
                run.observe(ask, current)
                status = ask('status')
                require(status.get('status') == 'pending' and status.get('operation') == 2,
                        'pending backfill changed across cold reopen')
                _control(ask, 'cancel 2', 'cancelled', require)
                _control(ask, f"activate 2 {current['cut']}", 'rejected', require)
                _check_view(ask, current, 1, 'scan', equal)
                client.ack(ask)

                next_state = run.change(current,
                    'UPDATE orders SET amount=22 WHERE order_id=102;', [('O', 102)])
                run.observe(ask, next_state)
                bag = _check_view(ask, next_state, 1, 'scan', equal)
                client.unit(ask, next_state, bag)
                client.ack(ask)

                _settle(run, ask, next_state, equal, require)
                _control(ask, f"build 3 1 {next_state['cut']}", 'pending', require)
                _control(ask, 'verify 3', 'verified', require)
                _control(ask, f"activate 3 {next_state['cut']}", 'active', require)
                run.observe(ask, next_state)
                _check_view(ask, next_state, 3, 'indexed', equal)
                later = run.change(next_state,
                    'UPDATE orders SET amount=23 WHERE order_id=102;', [('O', 102)])
                run.observe(ask, later)
                bag = _check_view(ask, later, 3, 'indexed', equal)
                client.unit(ask, later, bag)
                client.ack(ask)
                equal(client.call(ask, 'cancel', mutation=True), {'status': 'cancelled'})
                record('ms140_transition_cold_cancelled', boundary=boundary(later),
                       cancelled_operation=2, replacement_generation=3,
                       healthy_subscriber_after_cancel=True)
        finally:
            if client is not None:
                client.close()


def verified_cold(run, base, proof):
    equal, require, record = base.equal, proof.require, proof.record
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'view', W1_SQL, False
    with tempfile.TemporaryDirectory(prefix='ms140-verified-cold-') as directory:
        client = None
        try:
            with run.process('init', fault='manual', kill=True) as (ask, _):
                initial = _prepare(run, ask, equal, require)
                pin = _pin(run, ask, initial, equal)
                client = _subscription(run, ask, proof, initial, directory)
                _settle(run, ask, initial, equal, require)
                _control(ask, f"build 2 1 {initial['cut']}", 'pending', require)
                build_started = time.monotonic_ns()

                state_a = run.change(
                    initial,
                    'UPDATE orders SET amount=21 WHERE order_id=102;', [('O', 102)])
                run.observe(ask, state_a)
                bag_a = _check_view(ask, state_a, 1, 'scan', equal)
                client.unit(ask, state_a, bag_a)
                pending_ack = client.call(ask, 'ack', client.token, mutation=True)
                require(pending_ack == {'status': 'pending'},
                        f'A acknowledgement was not retained during build: {pending_ack!r}')
                _control(ask, 'verify 2', 'verified', require)
                verified_status = ask('status')
                require(verified_status.get('status') == 'verified'
                        and verified_status.get('operation') == 2,
                        f'candidate was not verified at applied A: {verified_status!r}')
                verify_elapsed_ms = (time.monotonic_ns() - build_started) // 1_000_000
                require(verify_elapsed_ms <= 20_000,
                        f'replacement verify exceeded its 20-second window: {verify_elapsed_ms} ms')
                _check_view(ask, state_a, 1, 'scan', equal)
                equal(ask('protected 1'), pin)
                record('ms140_transition_verified_before_crash', operation=2,
                       boundary=boundary(state_a), active_generation=1, active_plan='scan',
                       subscriber_boundary=boundary(state_a), ack_status='pending',
                       pin_boundary=boundary(initial), pin_id=pin['id'],
                       verify_elapsed_ms=verify_elapsed_ms)

            # Match the minimum object age before stale inspection, as in cancel-cold.
            time.sleep(2.3)
            observed_view, lifecycle = _inspect(run, base, proof, state_a)
            _view(lambda command: observed_view, state_a, sales(state_a), 1, 'scan')
            expected_protection = {
                'pin_cut': initial['cut'],
                'cuts': [initial['cut'], state_a['cut']],
                'acknowledged': [initial['cut'], None, None],
            }
            equal(lifecycle.get('protection'), expected_protection)
            require(lifecycle.get('status') == 'pending'
                    and lifecycle.get('operation') == 2,
                    f'cold reopen changed the pending candidate: {lifecycle!r}')
            record('ms140_transition_verified_cold', operation=2,
                   boundary=boundary(state_a), active_generation=1, active_plan='scan',
                   status=lifecycle['status'], volatile_verification_invalidated=True,
                   protection=lifecycle['protection'],
                   pin_boundary=boundary(initial), pin_id=pin['id'])

            with run.process('resume', fault='manual') as (ask, _):
                equal(ask(), {'ready': state_a['cut']})
                run.observe(ask, state_a)
                cold_pin = ask('protected 1')
                equal(cold_pin, pin)
                record('ms140_transition_verified_protection', pin=cold_pin,
                       pin_boundary=boundary(initial), inspected_boundary=boundary(state_a))
                pending_status = ask('status')
                require(pending_status.get('status') == 'pending'
                        and pending_status.get('operation') == 2,
                        f'pending candidate was not reconstituted: {pending_status!r}')

                rejected = ask(f"activate 2 {state_a['cut']}")
                require(type(rejected) is dict and rejected.get('status') == 'rejected',
                        f'unverified candidate activated after resume: {rejected!r}')
                equal(ask('status').get('status'), 'pending')
                _check_view(ask, state_a, 1, 'scan', equal)
                equal(ask('protected 1'), pin)
                record('ms140_transition_verified_reject_unverified', operation=2,
                       boundary=boundary(state_a), status='rejected',
                       active_generation=1, pin_boundary=boundary(initial), pin_id=pin['id'])

                # The nullable note changes the input mapping without changing W1 output.
                state_b = run.change(
                    state_a,
                    'ALTER TABLE orders ADD COLUMN note text COLLATE "C";'
                    'UPDATE orders SET amount=22 WHERE order_id=102;', [('O', 102)], mapping=2)
                run.observe(ask, state_b)
                equal(state_b['lineage']['mapping'], 2)
                bag_b = _check_view(ask, state_b, 1, 'scan', equal)
                require(bag_b != bag_a, 'B did not distinguish the preserved subscriber history')
                equal(ask('protected 1'), pin)

                _control(ask, 'verify 2', 'verified', require)
                reverified = ask('status')
                require(reverified.get('operation') == 2 and reverified.get('status') == 'verified',
                        f'catchup through B did not re-verify the candidate: {reverified!r}')
                _control(ask, f"activate 2 {state_b['cut']}", 'active', require)
                _check_view(ask, state_b, 2, 'indexed', equal)
                client.ack(ask)
                client.unit(ask, state_b, bag_b)
                client.ack(ask)
                equal(ask('protected 1'), pin)
                elapsed_ms = (time.monotonic_ns() - build_started) // 1_000_000
                require(elapsed_ms <= 20_000,
                        f'cold re-verify and activation exceeded its 20-second window: {elapsed_ms} ms')
                require(time.monotonic() - client.registered < 60,
                        'subscriber exceeded its 60-second clock before B acknowledgement')
                record('ms140_transition_verified_catchup', operation=2,
                       boundary=boundary(state_b), mapping=2,
                       bag=[[list(row), weight] for row, weight in sorted(bag_b.items())],
                       distinct_from_a=True, subscriber_boundary=boundary(state_b),
                       pin_boundary=boundary(initial), pin_id=pin['id'])
                record('ms140_transition_verified_active', operation=2, generation=2,
                       boundary=boundary(state_b), plan='indexed',
                       subscriber_boundary=boundary(state_b), protected_pin=True,
                       pin_boundary=boundary(initial), elapsed_ms=elapsed_ms)
                equal(ask('release 1'), {'status': 'released', 'id': 1})
                equal(client.call(ask, 'cancel', mutation=True), {'status': 'cancelled'})
        finally:
            if client is not None:
                client.close()


def exercise(run, base, proof, case):
    if case not in CASES:
        raise ValueError('unknown transition case')
    if case == 'replacement-drop':
        replacement_drop(run, base, proof)
    elif case == 'cancel-cold':
        cancel_cold(run, base, proof)
    elif case == 'auto-progress':
        auto_progress(run, base, proof)
    elif case == 'lag-grace':
        lag_grace(run, base, proof)
    else:
        verified_cold(run, base, proof)
