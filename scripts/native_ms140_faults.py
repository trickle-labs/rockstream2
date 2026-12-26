"""Bounded app-control loss and cold-recovery schedules for MS-140."""
import json
import select
import tempfile
import time
from pathlib import Path

from native_ms140_app import Client
from native_ms140_oracle import boundary, sales

CASES = (
    'register-lost',
    'register-dropped',
    'ack-snapshot-lost',
    'ack-live-lost',
    'expiry-renew-replay',
    'cancel-live-lost',
)
LIVE_CHANGE = 'UPDATE orders SET amount=25 WHERE order_id=102;'
FOLLOW_CHANGE = 'UPDATE orders SET amount=26 WHERE order_id=102;'
ORDER_102 = [('O', 102)]
RENEW_AFTER_MS = 50_000
LEASE_MS = 60_000
EXPIRY_MARGIN_SECONDS = 15
CLOCK_UNCERTAINTY_MS = 100


def _record(proof, name, **values):
    proof.record(name, **values)


def _require(proof, condition, message):
    proof.require(condition, message)


def _status(ask, command, expected):
    value = ask(command)
    if type(value) is not dict or value.get('status') != expected:
        raise AssertionError(f'{command.split()[0]} did not report {expected}')
    return value


def _has_error(value, expected):
    return type(value) is dict and value.get('error') == expected


def _check_sales(run, proof, state):
    bag = sales(state)
    _record(proof, 'ms140_fault_oracle', boundary=boundary(state), rows=len(bag))
    return bag


def _check_view(run, proof, ask, state):
    from native_ms130_oracle import snapshot, verify_view

    value = ask('view')
    verify_view(value, query=1, generation=1, plan='scan', cut=state['cut'],
                sequence=state['sequence'], bag=snapshot(run.sql, 1))
    _record(proof, 'ms140_fault_view', boundary=boundary(state), rows=len(value['rows']))


def _initial(run, base, proof, ask):
    # Readiness gates the source snapshot. Taking the snapshot first races worker startup.
    ready = ask()
    state = run.snapshot()
    base.equal(ready, {'ready': state['cut']})
    run.observe(ask, state)
    _check_sales(run, proof, state)
    _status(ask, f"build 1 0 {state['cut']}", 'pending')
    _status(ask, 'verify 1', 'verified')
    _status(ask, f"activate 1 {state['cut']}", 'active')
    _check_view(run, proof, ask, state)
    return state


def _advance(run, proof, ask, prior, statement):
    state = run.change(prior, statement, ORDER_102)
    run.observe(ask, state)
    _check_sales(run, proof, state)
    _check_view(run, proof, ask, state)
    return state


class Subscription:
    """A real app slot and its durable, local SQLite application state."""

    def __init__(self, slot, credential, directory, proof):
        self.slot, self.credential, self.directory, self.proof = slot, credential, directory, proof
        self.generation = self.request = 0
        self.binding = self.client = self.client_directory = None
        self.token = self.applied_token = self.ack_token = None
        self.acked_bag = {}

    def close(self):
        if self.client is not None:
            self.client.close()
            self.client = None

    def reopen(self):
        if self.binding is not None:
            self.close()
            self.client = Client(self.client_directory, self.binding, ('sales',))

    def command(self, operation, *, token=None, request=None, generation=None):
        generation = self.generation if generation is None else generation
        request = self.request + 1 if request is None else request
        body = f'app {self.slot} {self.credential} {generation} {request} {operation}'
        return body if token is None else f'{body} {token}'

    def register(self, ask, command=None):
        command = self.command('register') if command is None else command
        value = ask(command)
        if (type(value) is not dict or set(value) != {'status', 'generation', 'token', 'binding'}
                or value['status'] != 'registered' or value['generation'] != self.generation + 1
                or any(type(value[key]) is not str or not value[key]
                       for key in ('token', 'binding'))):
            raise AssertionError('registration outcome differs from the exact request')
        self.generation = value['generation']
        self.request = int(command.split()[4])
        self.binding = value['binding']
        self.client_directory = str(Path(self.directory) / f'generation-{self.generation}')
        Path(self.client_directory).mkdir(mode=0o700)
        self.token = self.ack_token = value['token']
        self.applied_token = None
        self.acked_bag = {}
        self.close()
        self.client = Client(self.client_directory, self.binding, ('sales',))
        _record(self.proof, 'ms140_fault_control', slot=self.slot, operation='register',
                request=self.request, generation=self.generation, outcome='registered')
        return value

    def status(self, ask, generation=None):
        return ask(self.command('status', request=0, generation=generation))

    def mutate(self, ask, operation, *, token=None, command=None):
        command = self.command(operation, token=token) if command is None else command
        value = ask(command)
        if 'error' not in value and value.get('status') != 'pending':
            self.request = int(command.split()[4])
            if operation == 'ack':
                self.ack_token = self.applied_token
                self.token = self.applied_token
                self.acked_bag = self.client.bag('sales')
        _record(self.proof, 'ms140_fault_control', slot=self.slot, operation=operation,
                request=int(command.split()[4]), outcome=value.get('status', value.get('error')))
        return value

    def pull(self, ask, token=None):
        token = self.token if token is None else token
        return ask(self.command('pull', token=token, request=0))

    def unit(self, ask, state, *, snapshot=False, start_token=None):
        if self.client is None:
            raise AssertionError('client is not registered')
        expected = sales(state)
        previous = {} if snapshot else dict(self.acked_bag)
        delta = [list(row) + [expected.get(row, 0) - previous.get(row, 0)]
                 for row in sorted(expected.keys() | previous.keys())
                 if expected.get(row, 0) != previous.get(row, 0)]
        if len(delta) > 8:
            raise AssertionError('sales fixture exceeds one bounded page')
        token = self.token if start_token is None else start_token
        prior_cursor = self.client.cursor
        identity = boundary(state)
        row_pages = 0
        for _ in range(12):
            frame = self.pull(ask, token)
            if (type(frame) is not dict or 'error' in frame
                    or (frame.get('sequence'), frame.get('cut'), frame.get('xid')) != identity
                    or frame.get('snapshot') is not snapshot):
                raise AssertionError('wrong or refused delivery unit')
            if frame['kind'] == 'rows':
                row_pages += 1
                if (frame['ordinal'] != 1 or frame['member'] != 'sales'
                        or frame['rows'] != delta):
                    raise AssertionError('signed delivery differs from the PostgreSQL bag delta')
            end = self.client.frame(frame)
            token = frame['token']
            if end is not None:
                if row_pages != 1 or self.client.bag('sales') != expected:
                    raise AssertionError('complete application bag differs from the exact PostgreSQL cut')
                self.token = self.applied_token = end
                _record(self.proof, 'ms140_fault_applied', slot=self.slot, boundary=identity,
                        snapshot=snapshot, rows=len(expected), replay=prior_cursor == end)
                return end
        raise AssertionError('delivery frame limit exceeded')

    def ack(self, ask):
        if self.applied_token is None:
            raise AssertionError('no complete application boundary to acknowledge')
        value = self.mutate(ask, 'ack', token=self.applied_token)
        if value != {'status': 'acked'}:
            raise AssertionError('complete-boundary acknowledgement failed')
        return value


def _new_subscription(run, proof, root, slot=0):
    directory = Path(root) / f'slot-{slot}'
    directory.mkdir(mode=0o700)
    return Subscription(slot, run.ms140_credentials[slot], str(directory), proof)


def _grant(ask, slot):
    value = ask(f'grant {slot} 1 1')
    if value != {'status': 'granted', 'revision': 1}:
        raise AssertionError('sales grant failed')


def _setup_snapshot(ask, proof, sub, state):
    _grant(ask, sub.slot)
    sub.register(ask)
    sub.unit(ask, state, snapshot=True)


def _check_bad_ack(ask, proof, sub):
    status = sub.status(ask)
    if (type(status) is not dict or status.get('generation') != sub.generation
            or status.get('request') != sub.request or status.get('status') != 'Snapshot'
            or status.get('last') is not None):
        raise AssertionError('unexpected snapshot state before negative acknowledgement')
    token = sub.applied_token
    forged = token[:-1] + ('0' if token[-1] != '0' else '1')
    rejected = ask(sub.command('ack', token=forged))
    if not _has_error(rejected, 'invalid acknowledgement'):
        raise AssertionError('incomplete or forged snapshot acknowledgement was not rejected')
    after = sub.status(ask)
    if after != status:
        raise AssertionError('negative acknowledgement changed durable slot state')
    _record(proof, 'ms140_fault_negative', operation='ack', request=sub.request + 1,
            outcome='invalid acknowledgement', state_unchanged=True)


def _stale_registration_control(ask, proof, sub):
    rejected = ask(sub.command('register', generation=0, request=2))
    if not _has_error(rejected, 'invalid request sequence'):
        raise AssertionError('skipped registration request was not rejected')
    state = sub.status(ask, generation=0)
    if state != {'status': 'Vacant', 'generation': 0, 'request': 0, 'last': None}:
        raise AssertionError('skipped request advanced the vacant slot')
    _record(proof, 'ms140_fault_negative', operation='register', request=2,
            outcome='invalid request sequence', state_unchanged=True)


def _marker(sub, operation):
    action = {'register': 'Register', 'ack': 'Ack', 'renew': 'Renew', 'cancel': 'Cancel'}[operation]
    return f'"request":{sub.request + 1},"action":"{action}"'.encode()


def _hold_control(run, proof, child, sub, operation, *, token=None):
    command = sub.command(operation, token=token)
    run.bucket.marker = _marker(sub, operation)
    event_start = len(run.bucket.mutation_events)
    run.bucket.arm('stall')
    child.stdin.write(command + '\n')
    child.stdin.flush()
    run.bucket.wait()
    candidates = run.bucket.mutation_events[event_start:]
    markers = [event for event in candidates if event.get('marker') is True]
    if len(markers) != 1:
        raise AssertionError('stall did not match exactly one native_silo marker event')
    event = markers[0]
    emitted = {'started_ns', 'ended_ns', 'method', 'keys', 'request_bytes', 'before',
               'marker', 'status', 'delivery', 'outcome'}
    if not emitted <= event.keys():
        raise AssertionError('native_silo marker event schema differs from the observed event')
    if event.get('method') != 'PUT' or type(event.get('keys')) is not list or len(event['keys']) != 1:
        raise AssertionError('app control did not emit one durable PUT key')
    key = event['keys'][0]
    if '/wal/' not in key:
        raise AssertionError('app control PUT was not a WAL mutation')
    if type(event['before']) is not dict or set(event['before']) != {key} or event['before'][key] is not None:
        raise AssertionError('app control WAL key was not a fresh native_silo mutation')
    # Proxy timestamps can use a different epoch than the supervised lease clock.
    selected_ms_upper = _supervised_ms(run) + CLOCK_UNCERTAINTY_MS
    _require(proof, run.bucket.active() == 1, 'storage request was not held in flight')
    if select.select([child.stdout], [], [], 0.15)[0]:
        raise AssertionError('app control replied while its durable PUT was stalled')
    _record(proof, 'ms140_fault_hit', operation=operation, slot=sub.slot,
            request=sub.request + 1, key=event['keys'][0], withheld_reply=True, in_flight=1,
            selected_ms_upper=selected_ms_upper)
    return command, event_start, selected_ms_upper


def _resolve_control(run, proof, operation, sub, event_start, resolution):
    if resolution == 'drop':
        run.bucket.release(resolution)
    run.drain()
    if not getattr(run, 'last_drain_reconciled', False):
        raise AssertionError('predecessor was not excluded and reconciled before inspection')
    events = [event for event in run.bucket.mutation_events[event_start:]
              if event.get('marker') is True]
    if len(events) != 1:
        raise AssertionError('resolved storage request lost its marker evidence')
    event = events[0]
    if 'after' not in event:
        raise AssertionError('native_silo event omitted its reconciled post-fault inventory')
    expected = ('ambiguous', 200) if resolution == 'lose' else ('not_sent', None)
    if (event.get('outcome'), event.get('status')) != expected:
        raise AssertionError('native_silo outcome differs from the requested fault')
    key = event['keys'][0]
    after = event.get('after')
    if type(after) is not dict or set(after) != {key}:
        raise AssertionError('native_silo post-fault inventory did not match the emitted WAL key')
    written = after[key]
    if resolution == 'lose' and (type(written) is not int or written <= 0):
        raise AssertionError('ambiguous durable PUT was not in the reconciled inventory')
    if resolution == 'drop' and written is not None:
        raise AssertionError('dropped PUT appeared in the reconciled inventory')
    _record(proof, 'ms140_fault_resolved', operation=operation, slot=sub.slot,
            request=sub.request + 1, action=resolution, outcome=event['outcome'],
            upstream_status=event['status'], key=key, marker=True, selected=resolution == 'lose')


def _cold_inspection(run, base, proof, state):
    start = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        value = json.loads(base.line(child.stdout))
        base.equal(child.wait(timeout=20), 0)
        base.equal(child.stdout.read(1), '')
    elapsed = time.monotonic_ns() - start
    _require(proof, elapsed <= 20_000_000_000, 'cold source-disabled inspection exceeded 20 seconds')
    observed = dict(value)
    view = observed.pop('view')
    lifecycle = observed.pop('lifecycle')
    proof.verify_inspection(observed, state, run.count)
    base.equal(lifecycle['status'], 'active')
    from native_ms130_oracle import snapshot, verify_view
    verify_view(view, query=1, generation=1, plan='scan', cut=state['cut'],
                sequence=state['sequence'], bag=snapshot(run.sql, 1))
    _record(proof, 'ms140_fault_cold_worker', boundary=boundary(state), elapsed_ns=elapsed,
            source_disabled=True, local_state_shared=False)
    run.drain()
    _, drained = proof.drain_process(run, expected_files=0,
                                     expected_continuation='Low', expected_ready_tail=896,
                                     allow_prior_expiring=True)
    if (type(drained) is not dict or drained.get('continuation') != 'Low'
            or drained.get('ready_tail') != 709):
        raise AssertionError('offline drain did not move Low/896 to Low/709 exactly once')
    _record(proof, 'ms140_fault_offline_drain', continuation='Low', before_tail=896,
            after_tail=709, drain_calls=1)
    time.sleep(1.2)
    return value


def _expired(value, *, last):
    if (type(value) is not dict
            or set(value) != {'error', 'sqlstate', 'last', 'earliest', 'resnapshot'}
            or value['error'] != 'RS_CURSOR_EXPIRED' or value['sqlstate'] != '55000'
            or value['last'] != last or value['resnapshot'] is not True
            or (value['earliest'] is not None and type(value['earliest']) is not int)):
        raise AssertionError('expiry response differs from the protocol contract')


def _supervised_ms(run):
    origin = getattr(run, 'ms140_origin', None)
    if type(origin) is not int or origin < 0:
        raise AssertionError('missing supervised delivery clock origin')
    elapsed = time.clock_gettime_ns(time.CLOCK_MONOTONIC) // 1_000_000
    return origin + elapsed


def _wait_until_ms(run, deadline_ms):
    while _supervised_ms(run) < deadline_ms:
        if hasattr(run, 'check_budget'):
            run.check_budget(EXPIRY_MARGIN_SECONDS)
        remaining = deadline_ms - _supervised_ms(run)
        time.sleep(min(0.25, max(0.001, remaining / 1000)))


def exercise(run, base, proof, case):
    """Fault one control, inspect one cold worker, drain once, then resume."""
    if case not in CASES:
        raise ValueError(f'unknown MS-140 fault case: {case}')
    if run.count != 5 or getattr(run, 'ms140_target', None) != 'sales' or run.ms140_direct:
        raise ValueError('fault cases require the five-result CDC sales fixture')
    if case == 'expiry-renew-replay' and hasattr(run, 'deadline'):
        needed = (RENEW_AFTER_MS + LEASE_MS) / 1000 + 25
        _require(proof, run.deadline - time.monotonic() > needed,
                 'fixture deadline lacks expiry and recovery margin')

    with tempfile.TemporaryDirectory(prefix='ms140-fault-app-') as root:
        sub = _new_subscription(run, proof, root)
        healthy = _new_subscription(run, proof, root, 1) if case == 'cancel-live-lost' else None
        try:
            operation = ('register' if case.startswith('register-') else
                         'ack' if case.startswith('ack-') else
                         'cancel' if case == 'cancel-live-lost' else 'renew')
            resolution = 'drop' if case == 'register-dropped' else 'lose'
            registered_floor_ms = None
            live = None
            with run.process('init', fault='manual', kill=True, delayed=True) as (ask, child):
                initial = _initial(run, base, proof, ask)
                if operation == 'register':
                    _grant(ask, sub.slot)
                    _stale_registration_control(ask, proof, sub)
                elif case == 'expiry-renew-replay':
                    _grant(ask, sub.slot)
                    registered_floor_ms = max(0, _supervised_ms(run) - CLOCK_UNCERTAINTY_MS)
                    sub.register(ask)
                    registered_upper_ms = _supervised_ms(run) + CLOCK_UNCERTAINTY_MS
                    sub.unit(ask, initial, snapshot=True)
                    _check_bad_ack(ask, proof, sub)
                    sub.ack(ask)
                    _wait_until_ms(run, registered_floor_ms + RENEW_AFTER_MS)
                    if _supervised_ms(run) >= registered_floor_ms + LEASE_MS:
                        raise AssertionError('renewal did not start before the original lease deadline')
                else:
                    _setup_snapshot(ask, proof, sub, initial)
                    _check_bad_ack(ask, proof, sub)
                    if case != 'ack-snapshot-lost':
                        sub.ack(ask)
                    if healthy is not None:
                        _setup_snapshot(ask, proof, healthy, initial)
                        healthy.ack(ask)
                    if case in ('ack-live-lost', 'cancel-live-lost'):
                        live = _advance(run, proof, ask, initial, LIVE_CHANGE)
                        if healthy is not None:
                            healthy.unit(ask, live)
                            healthy.ack(ask)
                        if case == 'ack-live-lost':
                            sub.unit(ask, live)
                    if case == 'cancel-live-lost':
                        begin = sub.pull(ask, sub.ack_token)
                        if begin.get('kind') != 'begin':
                            raise AssertionError('cancel did not stage a live begin frame')
                        sub.client.frame(begin)
                        rows = sub.pull(ask, begin['token'])
                        if rows.get('kind') != 'rows' or not rows.get('last'):
                            raise AssertionError('cancel did not stage the complete sales page')
                        sub.client.frame(rows)

                token = sub.applied_token if operation == 'ack' else None
                control, event_start, selected_ms_upper = _hold_control(
                    run, proof, child, sub, operation, token=token)
                if case == 'expiry-renew-replay' and selected_ms_upper >= registered_floor_ms + LEASE_MS:
                    raise AssertionError('renewal was selected at or after the original lease expiry')

                if resolution == 'lose':
                    run.bucket.release('lose')
                    _require(proof, child.poll() is None and run.bucket.active() > 0
                             and not select.select([child.stdout], [], [], 0.15)[0],
                             'control reply escaped before post-commit kill')
                    _record(proof, 'ms140_fault_remote_held', operation=operation, upstream=200)
                proof.stop_at_idle(child, run.bucket, held_wal=True)
                _require(proof, run.bucket.active() == 1 and not select.select([child.stdout], [], [], 0)[0],
                         'lost WAL stall or premature control reply while freezing owner')

            _resolve_control(run, proof, operation, sub, event_start, resolution)
            selected_state = initial if live is None else live
            _cold_inspection(run, base, proof, selected_state)

            with run.process('resume', fault='manual') as (ask, _):
                ready = ask()
                recovered = selected_state
                base.equal(ready, {'ready': recovered['cut']})
                run.observe(ask, recovered)
                _record(proof, 'ms140_fault_resume', case=case, boundary=boundary(recovered))
                if case.startswith('register-'):
                    status = sub.status(ask, generation=1)
                    if resolution == 'lose':
                        base.equal(status, {'status': 'Snapshot', 'generation': 1,
                                            'request': 1, 'last': None})
                    else:
                        if not _has_error(status, 'invalid identity'):
                            raise AssertionError('dropped registration disclosed or advanced the slot')
                        base.equal(sub.status(ask, generation=0),
                                   {'status': 'Vacant', 'generation': 0, 'request': 0, 'last': None})
                    value = sub.register(ask, control)
                    if value['generation'] != 1:
                        raise AssertionError('exact registration retry changed generation')
                    sub.unit(ask, recovered, snapshot=True)
                    sub.ack(ask)
                    next_state = _advance(run, proof, ask, recovered, LIVE_CHANGE)
                    sub.unit(ask, next_state)
                    sub.ack(ask)
                    _record(proof, 'ms140_fault_retry', case=case, boundary=boundary(next_state),
                            selected_before_retry=resolution == 'lose')
                elif case.startswith('ack-'):
                    expected_request = 2 if case == 'ack-snapshot-lost' else 3
                    base.equal(sub.status(ask), {'status': 'Tail', 'generation': 1,
                                                 'request': expected_request,
                                                 'last': boundary(recovered)[0]})
                    sub.reopen()
                    value = sub.mutate(ask, 'ack', token=sub.applied_token, command=control)
                    if value != {'status': 'acked'}:
                        raise AssertionError('exact complete-boundary ACK retry failed')
                    follow = FOLLOW_CHANGE if case == 'ack-live-lost' else LIVE_CHANGE
                    next_state = _advance(run, proof, ask, recovered, follow)
                    sub.unit(ask, next_state)
                    sub.ack(ask)
                    _record(proof, 'ms140_fault_retry', case=case, boundary=boundary(next_state),
                            selected_before_retry=True, request=expected_request,
                            distinct_update=case == 'ack-live-lost')
                elif case == 'cancel-live-lost':
                    base.equal(sub.status(ask), {'status': 'Cancelled', 'generation': 1,
                                                 'request': 3, 'last': boundary(initial)[0]})
                    sub.reopen()
                    healthy.reopen()
                    value = sub.mutate(ask, 'cancel', command=control)
                    if value != {'status': 'cancelled'}:
                        raise AssertionError('exact cancellation retry failed')
                    if not _has_error(sub.pull(ask, sub.ack_token), 'inactive'):
                        raise AssertionError('cancelled slot accepted its old cursor')
                    next_state = _advance(run, proof, ask, recovered, FOLLOW_CHANGE)
                    healthy.unit(ask, next_state)
                    healthy.ack(ask)
                    _record(proof, 'ms140_fault_retry', case=case, boundary=boundary(next_state),
                            cancelled=True, healthy_slot=healthy.slot, distinct_update=True)
                else:
                    base.equal(sub.status(ask), {'status': 'Tail', 'generation': 1,
                                                 'request': 3, 'last': boundary(initial)[0]})
                    sub.reopen()
                    value = sub.mutate(ask, 'renew', command=control)
                    if value != {'status': 'renewed'}:
                        raise AssertionError('exact renewal retry failed')
                    live = _advance(run, proof, ask, initial, LIVE_CHANGE)
                    sub.unit(ask, live)
                    sub.close()
                    sub.reopen()
                    _wait_until_ms(run, registered_upper_ms + LEASE_MS + CLOCK_UNCERTAINTY_MS)
                    replay_ms = _supervised_ms(run)
                    _require(proof, registered_upper_ms + LEASE_MS < replay_ms <
                             registered_floor_ms + RENEW_AFTER_MS + LEASE_MS - CLOCK_UNCERTAINTY_MS,
                             'missed the distinguishing renewed lease interval')
                    base.equal(sub.status(ask), {'status': 'Tail', 'generation': 1,
                                                'request': 3, 'last': boundary(initial)[0]})
                    previous_cursor = sub.client.cursor
                    replay_end = sub.unit(ask, live, start_token=sub.ack_token)
                    if previous_cursor != replay_end:
                        raise AssertionError('cold application replay advanced its durable cursor twice')
                    sub.ack(ask)
                    follow = _advance(run, proof, ask, live, FOLLOW_CHANGE)
                    sub.unit(ask, follow)
                    sub.ack(ask)
                    _record(proof, 'ms140_expiry_renewal_won', renewed_at_upper_ms=selected_ms_upper,
                            registration_floor_ms=registered_floor_ms, registration_upper_ms=registered_upper_ms,
                            replay_ms=replay_ms, replay=boundary(live), replay_idempotent=True)
                    expiry_ms = selected_ms_upper + LEASE_MS
                    expiry_wait_ms = expiry_ms + CLOCK_UNCERTAINTY_MS
                    _wait_until_ms(run, expiry_wait_ms)
                    if _supervised_ms(run) < expiry_wait_ms:
                        raise AssertionError('expiry wait ended early')
                    status = sub.status(ask)
                    if (type(status) is not dict or type(status.get('generation')) is not int
                            or type(status.get('request')) is not int
                            or status['generation'] != 1 or status['request'] != 5):
                        raise AssertionError('expired status lost the last committed request')
                    _expired({k: v for k, v in status.items() if k not in ('generation', 'request')},
                             last=boundary(follow)[0])
                    _expired(sub.mutate(ask, 'renew'), last=boundary(follow)[0])
                    _expired(sub.pull(ask, sub.ack_token), last=boundary(follow)[0])
                    old_token = sub.ack_token
                    fresh = sub.register(ask)
                    if fresh['generation'] != 2:
                        raise AssertionError('expired slot did not advance its generation')
                    sub.unit(ask, follow, snapshot=True)
                    sub.ack(ask)
                    old = ask(sub.command('pull', token=old_token, request=0, generation=1))
                    if not _has_error(old, 'invalid identity'):
                        raise AssertionError('old generation did not return invalid identity')
                    _record(proof, 'ms140_expiry_renewal_lost', expired_at_upper_ms=expiry_ms,
                            expiry_wait_ms=expiry_wait_ms,
                            resnapshot=boundary(follow), generation=2, old_generation_denied=True)
        finally:
            sub.close()
            if healthy is not None:
                healthy.close()
