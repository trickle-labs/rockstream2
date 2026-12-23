"""Bounded MS-140 application-control loss and cold-replay schedules.

The dispatcher owns fresh-fixture admission and the campaign deadline. Each
case uses the existing private sales installation and its real Silo fault proxy.
"""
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

# Renew in the final two seconds of the original lease. The replacement lease
# must win the old expiry race and still expire before the 120-second hard cap.
RENEW_AFTER_MS = 58_000
LEASE_MS = 60_000
LIVE_CHANGE = "UPDATE orders SET amount=25 WHERE order_id=102;"
LIVE_KEYS = [('O', 102)]


def _record(proof, name, **values):
    proof.record(name, **values)


def _require(proof, condition, message):
    proof.require(condition, message)


def _check_sales(run, proof, state):
    # sales() reconstructs the bag from source images and compares it with the
    # PostgreSQL result captured at this exact source cut.
    bag = sales(state)
    _record(proof, 'ms140_fault_oracle', boundary=boundary(state), rows=len(bag))
    return bag


def _check_view(run, proof, ask, state):
    from native_ms130_oracle import snapshot, verify_view

    value = ask('view')
    expected = snapshot(run.sql, 1)
    verify_view(value, query=1, generation=1, plan='scan', cut=state['cut'],
                sequence=state['sequence'], bag=expected)
    _record(proof, 'ms140_fault_view', boundary=boundary(state), generation=1,
            rows=len(value['rows']))


def _ready(run, base, proof, ask):
    state = run.snapshot()
    base.equal(ask(), {'ready': state['cut']})
    run.observe(ask, state)
    _check_sales(run, proof, state)
    return state


def _active_installation(run, base, proof):
    with run.process('init', fault='manual') as (ask, _):
        state = _ready(run, base, proof, ask)
        base.equal(ask(f"build 1 0 {state['cut']}"), {'status': 'pending'})
        base.equal(ask('verify 1'), {'status': 'verified'})
        base.equal(ask(f"activate 1 {state['cut']}"), {'status': 'active'})
        _check_view(run, proof, ask, state)
    return state


def _advance(run, proof, ask, prior, statement=LIVE_CHANGE, keys=LIVE_KEYS):
    state = run.change(prior, statement, keys)
    run.observe(ask, state)
    _check_sales(run, proof, state)
    _check_view(run, proof, ask, state)
    return state


class Subscription:
    """One real app slot plus a durable local SQLite application state."""

    def __init__(self, slot, credential, directory, proof):
        self.slot, self.credential, self.directory, self.proof = slot, credential, directory, proof
        self.generation = 0
        self.request = 0
        self.binding = None
        self.client = None
        self.client_directory = None
        self.token = None
        self.applied_token = None
        self.ack_token = None
        self.acked_bag = {}

    def close(self):
        if self.client is not None:
            self.client.close()
            self.client = None

    def reopen(self):
        if self.binding is None:
            return
        self.close()
        self.client = Client(self.client_directory, self.binding, ('sales',))

    def command(self, operation, *, token=None, request=None, generation=None):
        generation = self.generation if generation is None else generation
        request = self.request + 1 if request is None else request
        body = f'app {self.slot} {self.credential} {generation} {request} {operation}'
        return body if token is None else f'{body} {token}'

    def register_command(self):
        return self.command('register', generation=self.generation, request=self.request + 1)

    def register(self, ask, command=None):
        command = self.register_command() if command is None else command
        value = ask(command)
        if (type(value) is not dict or set(value) != {'status', 'generation', 'token', 'binding'}
                or value['status'] != 'registered' or value['generation'] != self.generation + 1
                or any(type(value[k]) is not str or not value[k] for k in ('token', 'binding'))):
            raise AssertionError('registration outcome differs from exact request')
        self.generation = value['generation']
        self.request += 1
        self.binding = value['binding']
        self.client_directory = str(Path(self.directory) / f'generation-{self.generation}')
        Path(self.client_directory).mkdir(mode=0o700)
        self.token = self.ack_token = value['token']
        self.acked_bag = {}
        self.close()
        self.client = Client(self.client_directory, self.binding, ('sales',))
        _record(self.proof, 'ms140_fault_control', slot=self.slot, operation='register',
                request=self.request, generation=self.generation, outcome='registered')
        return value

    def status(self, ask, generation=None):
        generation = self.generation if generation is None else generation
        return ask(self.command('status', request=0, generation=generation))

    def mutate(self, ask, operation, token=None, command=None):
        command = self.command(operation, token=token) if command is None else command
        value = ask(command)
        if 'error' not in value and value.get('status') != 'pending':
            self.request += 1
            if operation == 'ack':
                self.ack_token = token
                self.token = token
                self.acked_bag = self.client.bag('sales')
        _record(self.proof, 'ms140_fault_control', slot=self.slot, operation=operation,
                request=int(command.split()[4]), outcome=value.get('status', value.get('error')))
        return value

    def pull(self, ask, token=None):
        token = self.token if token is None else token
        return ask(self.command('pull', token=token, request=0))

    def unit(self, ask, state, snapshot=False, start_token=None):
        if self.client is None:
            raise AssertionError('client is not registered')
        expected = sales(state)
        previous = {} if snapshot else dict(self.acked_bag)
        expected_delta = [list(row) + [expected.get(row, 0) - previous.get(row, 0)]
                          for row in sorted(expected.keys() | previous.keys())
                          if expected.get(row, 0) != previous.get(row, 0)]
        if len(expected_delta) > 8:
            raise AssertionError('sales fixture exceeds one bounded page')
        token = self.token if start_token is None else start_token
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
                if frame['ordinal'] != 1 or frame['member'] != 'sales' or frame['rows'] != expected_delta:
                    raise AssertionError('signed delivery differs from independent PostgreSQL bag delta')
            end = self.client.frame(frame)
            token = frame['token']
            if end is not None:
                if row_pages != 1 or self.client.bag('sales') != expected:
                    raise AssertionError('complete application bag differs from exact PostgreSQL cut')
                self.token = self.applied_token = end
                _record(self.proof, 'ms140_fault_applied', slot=self.slot, boundary=identity,
                        snapshot=snapshot, rows=len(expected), replay=self.client.cursor == end)
                return end
        raise AssertionError('delivery frame limit exceeded')

    def ack_command(self):
        if self.applied_token is None:
            raise AssertionError('no complete application boundary to acknowledge')
        return self.command('ack', token=self.applied_token)

    def ack(self, ask):
        value = self.mutate(ask, 'ack', token=self.applied_token)
        if value != {'status': 'acked'}:
            raise AssertionError('complete-boundary acknowledgement failed')
        return value


def _grant(run, base, ask, slot, revision=1):
    base.equal(ask(f'grant {slot} {revision} 1'), {'status': 'granted', 'revision': revision})


def _new_subscription(run, proof, root, slot=0):
    directory = Path(root) / f'slot-{slot}'
    directory.mkdir(mode=0o700)
    return Subscription(slot, run.ms140_credentials[slot], str(directory), proof)


def _setup_slot(run, base, proof, ask, sub, state):
    _grant(run, base, ask, sub.slot)
    sub.register(ask)
    sub.unit(ask, state, snapshot=True)
    return sub


def _fault_marker(sub, operation):
    action = {'register': 'Register', 'ack': 'Ack', 'renew': 'Renew', 'cancel': 'Cancel'}[operation]
    return f'"request":{sub.request + 1},"action":"{action}"'.encode()


def _stalled_request(run, base, proof, sub, operation, *, token=None, resolution='lose'):
    """Observe one app request blocked at a real WAL PUT, kill, then resolve it."""
    command = sub.command(operation, token=token)
    marker = _fault_marker(sub, operation)
    run.bucket.marker = marker
    event_start = len(run.bucket.mutation_events)
    with run.process(fault=None, kill=True, delayed=True) as (ask, child):
        ready = ask()
        base.equal(ready, {'ready': run.snapshot()['cut']})
        run.bucket.arm('stall')
        sent_wall_ms = time.time_ns() // 1_000_000
        sent_monotonic_ns = time.monotonic_ns()
        child.stdin.write(command + '\n')
        child.stdin.flush()
        run.bucket.wait()
        stalled = run.bucket.mutation_events[-1]
        # The proxy sees the serialized PUT after the owner chose its wall-clock
        # transition time; rounding up keeps the post-renewal expiry check late.
        elapsed_ns = max(0, stalled['started_ns'] - sent_monotonic_ns)
        accepted_ms = sent_wall_ms + (elapsed_ns + 999_999) // 1_000_000
        _require(proof, run.bucket.active() == 1, 'fault did not hold one storage request')
        if select.select([child.stdout], [], [], 0.15)[0]:
            raise AssertionError('application control replied before the stalled durable write')
        _record(proof, 'ms140_fault_hit', operation=operation, slot=sub.slot,
                request=sub.request + 1, action=resolution, withheld_reply=True,
                in_flight=run.bucket.active())
    run.bucket.release(resolution)
    run.drain()
    events = [event for event in run.bucket.mutation_events[event_start:] if event.get('marker')]
    if len(events) != 1 or events[0].get('method') != 'PUT':
        raise AssertionError('fault did not match the intended serialized application control')
    event = events[0]
    expected = ('ambiguous', 200) if resolution == 'lose' else ('not_sent', None)
    if (event.get('outcome'), event.get('status')) != expected:
        raise AssertionError('real stalled PUT outcome differs from the selected fault')
    _record(proof, 'ms140_fault_resolved', operation=operation, slot=sub.slot,
            request=sub.request + 1, action=resolution, outcome=event['outcome'],
            upstream_status=event['status'], marker=True, accepted_ms_estimate=accepted_ms)
    return command, accepted_ms


def _cold_inspect(run, base, proof, state):
    _require(proof, getattr(run, 'last_drain_reconciled', False),
             'predecessor was not excluded and drained before cold inspection')
    started = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        value = json.loads(base.line(child.stdout))
        base.equal(child.wait(timeout=20), 0)
        base.equal(child.stdout.read(1), '')
    _require(proof, time.monotonic_ns() - started <= 20_000_000_000,
             'cold source-disabled inspection exceeded 20 seconds')
    observed = dict(value)
    view = observed.pop('view')
    lifecycle = observed.pop('lifecycle')
    proof.verify_inspection(observed, state, run.count)
    base.equal(lifecycle['status'], 'active')
    from native_ms130_oracle import snapshot, verify_view
    verify_view(view, query=1, generation=1, plan='scan', cut=state['cut'],
                sequence=state['sequence'], bag=snapshot(run.sql, 1))
    _record(proof, 'ms140_fault_cold_worker', boundary=boundary(state),
            elapsed_ns=time.monotonic_ns() - started, source_disabled=True,
            predecessor_excluded=True, drain_verified=True, local_state_shared=False)
    run.drain()
    proof.drain_process(run, expected_files=0, expected_continuation='Low',
                        expected_ready_tail=896, allow_prior_expiring=True)
    return value


def _read_registration_status(sub, ask):
    # A lost register reply leaves the caller unsure whether generation advanced.
    status = sub.status(ask, generation=1)
    if status.get('error'):
        status = sub.status(ask, generation=0)
    return status


def _wait_until_ms(run, proof, deadline_ms):
    while time.time_ns() // 1_000_000 < deadline_ms:
        if hasattr(run, 'check_budget'):
            run.check_budget(1)
        remaining = deadline_ms - time.time_ns() // 1_000_000
        time.sleep(min(0.25, remaining / 1000))


def exercise(run, base, proof, case):
    """Run one fault schedule against a fresh, exclusive MS-140 sales fixture."""
    if case not in CASES:
        raise ValueError(f'unknown MS-140 fault case: {case}')
    if run.count != 5 or getattr(run, 'ms140_target', None) != 'sales' or run.ms140_direct:
        raise ValueError('fault cases require the five-result CDC sales fixture')

    state = _active_installation(run, base, proof)
    if case == 'expiry-renew-replay':
        _expiry_renew_replay(run, base, proof, state)
        return

    with tempfile.TemporaryDirectory(dir='/private/tmp', prefix='ms140-fault-app-') as root:
        sub = _new_subscription(run, proof, root)
        healthy = _new_subscription(run, proof, root, 1) if case == 'cancel-live-lost' else None
        try:
            if case in ('register-lost', 'register-dropped'):
                with run.process(fault='manual') as (ask, _):
                    base.equal(ask(), {'ready': state['cut']})
                    run.observe(ask, state)
                    _grant(run, base, ask, sub.slot)
                action = 'lose' if case == 'register-lost' else 'drop'
                exact, _ = _stalled_request(run, base, proof, sub, 'register', resolution=action)
                _cold_inspect(run, base, proof, state)
                with run.process(fault='manual') as (ask, _):
                    base.equal(ask(), {'ready': state['cut']})
                    run.observe(ask, state)
                    status = _read_registration_status(sub, ask)
                    expected = ({'status': 'Snapshot', 'generation': 1, 'request': 1, 'last': None}
                                if action == 'lose' else
                                {'status': 'Vacant', 'generation': 0, 'request': 0, 'last': None})
                    base.equal(status, expected)
                    value = sub.register(ask, exact)
                    _require(proof, value['generation'] == 1, 'registration retry changed generation')
                    sub.unit(ask, state, snapshot=True)
                    sub.ack(ask)
                    follow = _advance(run, proof, ask, state)
                    sub.unit(ask, follow)
                    sub.ack(ask)
                    _record(proof, 'ms140_fault_retry', case=case, boundary=boundary(follow),
                            selected_before_retry=action == 'lose')
                return

            with run.process(fault='manual') as (ask, _):
                base.equal(ask(), {'ready': state['cut']})
                run.observe(ask, state)
                _setup_slot(run, base, proof, ask, sub, state)
                if case != 'ack-snapshot-lost':
                    sub.ack(ask)
                if healthy is not None:
                    _setup_slot(run, base, proof, ask, healthy, state)
                    healthy.ack(ask)
                if case == 'ack-snapshot-lost':
                    state_for_recovery = state
                    token = sub.applied_token
                elif case == 'ack-live-lost':
                    live = _advance(run, proof, ask, state)
                    sub.unit(ask, live)
                    state_for_recovery = live
                    token = sub.applied_token
                elif case == 'cancel-live-lost':
                    live = _advance(run, proof, ask, state)
                    healthy.unit(ask, live)
                    healthy.ack(ask)
                    # Keep a real partial unit in the local client's private staging area.
                    partial = sub.pull(ask, sub.ack_token)
                    if partial.get('kind') != 'begin':
                        raise AssertionError('cancellation did not start at the live envelope')
                    sub.client.frame(partial)
                    partial = sub.pull(ask, partial['token'])
                    if partial.get('kind') != 'rows':
                        raise AssertionError('sales page missing before cancellation')
                    sub.client.frame(partial)
                    state_for_recovery = live
                    token = None
                else:
                    raise AssertionError('unhandled fault case')

            if case.startswith('ack-'):
                command, _ = _stalled_request(run, base, proof, sub, 'ack', token=token)
            else:
                command, _ = _stalled_request(run, base, proof, sub, 'cancel', resolution='lose')
            _cold_inspect(run, base, proof, state_for_recovery)
            sub.reopen()
            if healthy is not None:
                healthy.reopen()
            with run.process(fault='manual') as (ask, _):
                base.equal(ask(), {'ready': state_for_recovery['cut']})
                run.observe(ask, state_for_recovery)
                if case.startswith('ack-'):
                    expected_request = 2 if case == 'ack-snapshot-lost' else 3
                    expected_last = boundary(state_for_recovery)[0]
                    status = sub.status(ask)
                    base.equal(status, {'status': 'Tail', 'generation': 1,
                                        'request': expected_request, 'last': expected_last})
                    value = sub.mutate(ask, 'ack', token=sub.applied_token, command=command)
                    base.equal(value, {'status': 'acked'})
                    sub.ack_token = sub.applied_token
                    sub.token = sub.applied_token
                    sub.acked_bag = sub.client.bag('sales')
                    next_state = _advance(run, proof, ask, state_for_recovery)
                    sub.unit(ask, next_state)
                    sub.ack(ask)
                    _record(proof, 'ms140_fault_retry', case=case, boundary=boundary(next_state),
                            selected_before_retry=True, request=expected_request)
                else:
                    status = sub.status(ask)
                    base.equal(status, {'status': 'Cancelled', 'generation': 1, 'request': 3,
                                        'last': boundary(state)[0]})
                    base.equal(sub.mutate(ask, 'cancel', command=command), {'status': 'cancelled'})
                    error = sub.pull(ask, sub.ack_token)
                    if error != {'error': 'inactive'}:
                        raise AssertionError('cancelled slot accepted a stale cursor')
                    current = _advance(run, proof, ask, state_for_recovery)
                    healthy.unit(ask, current)
                    healthy.ack(ask)
                    _record(proof, 'ms140_fault_retry', case=case, boundary=boundary(current),
                            cancelled=True, healthy_slot=healthy.slot)
        finally:
            sub.close()
            if healthy is not None:
                healthy.close()

def _expiry_renew_replay(run, base, proof, initial):
    with tempfile.TemporaryDirectory(dir='/private/tmp', prefix='ms140-expiry-app-') as root:
        sub = _new_subscription(run, proof, root)
        try:
            with run.process(fault='manual') as (ask, _):
                base.equal(ask(), {'ready': initial['cut']})
                run.observe(ask, initial)
                _setup_slot(run, base, proof, ask, sub, initial)
                sub.ack(ask)
            created_ms = time.time_ns() // 1_000_000
            _wait_until_ms(run, proof, created_ms + RENEW_AFTER_MS)
            live = None
            renewal_command, renewed_ms = _stalled_request(
                run, base, proof, sub, 'renew', resolution='lose')
            _cold_inspect(run, base, proof, initial)
            with run.process(fault='manual', kill=True) as (ask, _):
                base.equal(ask(), {'ready': initial['cut']})
                run.observe(ask, initial)
                status = sub.status(ask)
                base.equal(status, {'status': 'Tail', 'generation': 1, 'request': 3,
                                    'last': boundary(initial)[0]})
                renewed = sub.mutate(ask, 'renew', command=renewal_command)
                base.equal(renewed, {'status': 'renewed'})
                live = _advance(run, proof, ask, initial)
                sub.unit(ask, live)
                # The worker and the server's unacknowledged cursor disappear here.
                # Local SQLite has the complete A bag but still records S as the ack.
            _cold_inspect(run, base, proof, live)
            sub.reopen()
            _require(proof, sub.client.bag('sales') == sales(live),
                     'client lost its applied but unacknowledged envelope')
            with run.process(fault='manual') as (ask, _):
                base.equal(ask(), {'ready': live['cut']})
                run.observe(ask, live)
                status = sub.status(ask)
                base.equal(status, {'status': 'Tail', 'generation': 1, 'request': 3,
                                    'last': boundary(initial)[0]})
                sub.unit(ask, live, start_token=sub.ack_token)
                _require(proof, sub.client.bag('sales') == sales(live),
                         'replayed transaction was applied more than once')
                sub.ack(ask)
                _record(proof, 'ms140_expiry_renewal_won', renewed_ms=renewed_ms,
                        registration_ms=created_ms, replay=boundary(live))
                expiry_ms = renewed_ms + LEASE_MS
            _wait_until_ms(run, proof, expiry_ms)
            with run.process(fault='manual') as (ask, _):
                base.equal(ask(), {'ready': live['cut']})
                run.observe(ask, live)
                expired = sub.mutate(ask, 'renew')
                if expired.get('error') != 'RS_CURSOR_EXPIRED':
                    raise AssertionError('renewal won at or after exact lease expiry')
                replay = sub.pull(ask, sub.ack_token)
                if replay.get('error') != 'RS_CURSOR_EXPIRED':
                    raise AssertionError('replay selected after lease expiry')
                old_token = sub.ack_token
                fresh = sub.register(ask)
                if fresh['generation'] != 2:
                    raise AssertionError('expired slot did not advance its generation')
                sub.unit(ask, live, snapshot=True)
                sub.ack(ask)
                old = ask(sub.command('pull', token=old_token, request=0, generation=1))
                if old.get('error') != 'denied':
                    raise AssertionError('old generation survived resnapshot')
                _record(proof, 'ms140_expiry_renewal_lost', expired_at_ms=expiry_ms,
                        resnapshot=boundary(live), generation=2, old_generation_denied=True)
        finally:
            sub.close()
