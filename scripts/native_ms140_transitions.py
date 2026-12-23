"""Bounded MS-140 lifecycle and delivery transition exercises."""
import json
import tempfile
import time
from pathlib import Path

from native_ms140_combined import W1_SQL, ViewSubscription, _view
from native_ms140_oracle import boundary, sales

CASES = ('replacement-drop', 'cancel-cold')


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


def _subscription(run, ask, proof, state, directory):
    client_dir = Path(directory) / 'slot-0'
    client_dir.mkdir(mode=0o700)
    client = ViewSubscription(0, run.ms140_credentials[0], str(client_dir), proof.record)
    proof.require(ask('grant 0 1 1') == {'status': 'granted', 'revision': 1},
                  'subscription grant failed')
    client.register(ask)
    client.unit(ask, state, sales(state), snapshot=True)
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


def _settle(run, ask, state, equal, require):
    ask('maintain')
    time.sleep(2.3)
    ask('collect')
    stats = ask('stats')
    inventory = run.bucket.inventory()
    equal(stats['cut'], state['cut'])
    equal(stats['delivery_live'], 1)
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


def exercise(run, base, proof, case):
    if case not in CASES:
        raise ValueError('unknown transition case')
    if case == 'replacement-drop':
        replacement_drop(run, base, proof)
    else:
        cancel_cold(run, base, proof)
