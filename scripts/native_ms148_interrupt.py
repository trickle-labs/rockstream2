"""One supervised MS-148 short history, invoked by native_ms148_sustain --interrupt."""
import argparse
import hashlib
import json
import select
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

from native_lifecycle_faults import boundary as intent_boundary
from native_lifecycle_fixture import DEFAULT_DAEMON, base, replacement as proof
from native_ms140_faults import _hold_control, _resolve_control
from native_ms140_oracle import boundary, sales

equal, require = base.equal, proof.require
now = time.monotonic_ns
SECOND = 10**9
# MS-148 E+T+8O must be strictly below 1,536 objects. One over 134
# after every baseline object has been retired still prevents a Build.
SYNTHETIC = 135
PREVENTIVE_OBJECTS, PREVENTIVE_BYTES = 384, 80 << 20

DELIVERY = ('lag3', 'lag4', 'sink', 'renew-drop', 'absolute')
LIFECYCLE = ('build', 'tail4', 'inline', 'cancel', 'activate', 'drop', 'rebuild', 'pressure')
PHYSICAL = ('flush', 'output', 'selected', 'stalled')
OFFLINE = ('drain', 'owner', 'fence', 'dependency')
# 'stalled' is a matched Phase C control. Each of the other 24 is one Phase D fork.
CASES = ('seed', 'after', 'held', 'refusal') + LIFECYCLE + PHYSICAL + OFFLINE + DELIVERY


def control(h, text, outcome, debit=0):
    result = h.ask(text)
    h.record('d_control', command=text, result=result)
    equal(result['status'], outcome)
    if outcome != 'rejected':
        equal(result['operation'], int(text.split()[1]))
    if outcome == 'active':
        h.generation = result['operation']
    elif outcome == 'dropped':
        h.generation = None
    if debit:
        h.observe(text.split()[0], debit=debit)
    return result


def activate(h, op, *, pending=False):
    cut = h.state['cut']
    if not pending:
        control(h, f'build {op} 0 {cut}', 'pending', h.n + 1)
    ready = control(h, f'verify {op}', 'verified')
    equal(ready['copied'], h.n)
    control(h, f'activate {op} {cut}', 'active', h.n + 1)


def excluded(h, confirmed):
    run = h.run
    b = run.bucket
    status = run.slot_status()
    equal([status['active'], status['confirmed']], [False, confirmed])
    stats = b.stats()
    require(run.last_drain_reconciled and not b.active() and not b.pending_puts
            and not b.unresolved_puts and not b.mutation_truncated and not stats['operations_inflight']
            and not stats['wire_handler_iterations'] and not stats['transport_failure_total']
            and not stats['containment_stops'] and not stats['failed_deletes'],
            'predecessor not excluded or unresolved I/O')
    listing = b.inventory()
    equal(listing, b.inventory_snapshot())
    h.record('d_quiescent', slot_name=run.slot, slot=status, inventory=listing, stats=stats)


def hit(h, site, command=None):
    if command:
        print(command, file=h.child.stdin, flush=True)
    equal(base.line(h.child.stderr), f'HIT {site}')
    proof.stop_at_idle(h.child, h.run.bucket)
    require(not select.select([h.child.stdout], [], [], 0)[0], 'premature reply')
    h.record('d_hit', site=site, command=command)


def inspect(h):
    # No PostgreSQL socket is supplied. This inspection itself spends an owner.
    start = now()
    with h.run.worker('inspect-stale') as child:
        result = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    require(now() - start <= 20 * SECOND, 'cold inspection deadline')
    h.run.drain()
    status, view = result.pop('lifecycle'), result.pop('view')
    epoch = proof.verify_inspection(result, h.state, h.run.count)
    equal(status, {'status': 'absent'})
    equal(view, {'error': 'absent'})
    h.record('d_inspection', cut=h.state['cut'], epoch=epoch, elapsed_ns=now() - start)
    return epoch


def drain(h, epoch, files, *, interrupt=False):
    expected = dict(expected_files=files, expected_continuation='Low', expected_ready_tail=896,
                    expected_verified_epoch=epoch, allow_prior_expiring=True)
    if interrupt:
        proof.drain_process(h.run, fault='drain-owner-before-flush', **expected)
    _, result = proof.drain_process(h.run, **expected)
    equal([result['continuation'], result['ready_tail']], ['Low', 709])
    time.sleep(1.2)


def offline(h, case):
    run, b = h.run, h.run.bucket
    h.open()
    refs = h.ask('references')
    proof.check_id_highwater_sample(refs)
    required = proof.reference_keys(run, refs)
    equal(refs['inventory']['verified_suffix_files'], 0)
    h.worker.close()
    excluded(h, h.state['cut'])
    h.record('d_offline', refs=refs)
    if case == 'drain':
        drain(h, inspect(h), 0, interrupt=True)
    elif case == 'dependency':
        before = b.inventory()
        offset = len(b.mutation_events)
        denied = set()
        exchange = b._exchange

        def capture(method, path, headers, body):
            result = exchange(method, path, headers, body)
            if method == 'GET' and result and result[0] == 403:
                denied.add(unquote(urlsplit(path).path).lstrip('/').partition('/')[2])
            return result

        b._exchange = capture
        try:
            b.arm('deny')
            run.reject('native: ', mode='resume')
            b.release()
        finally:
            b._exchange = exchange
        run.drain()
        equal(b.inventory(), before)
        equal(len(b.mutation_events), offset)
        selected = proof.reference_keys(run, dict(refs, protected=[]))
        require(denied & selected, 'no selected object denied')
        h.record('d_denied', keys=sorted(denied), selected=sorted(selected), status=403)
    else:
        site = 'owner-before-write' if case == 'fence' else 'owner-durable'
        inventory = proof.interrupt_at(run, 'resume', site, h.epoch, required)
        floor = refs['head']['replay_after_wal_id']
        suffix = {int(Path(k).stem): size for k, size in inventory.items()
                  if '/wal/' in k and int(Path(k).stem) > floor}
        equal(suffix.pop(floor + 1), 0)
        if case == 'owner':
            require(suffix.pop(floor + 2) > 0, 'missing owner WAL')
            drain(h, h.epoch + 1, 2)
        equal(suffix, {})
    excluded(h, h.state['cut'])
    h.open()


def committed(h, case):
    run, b = h.run, h.run.bucket
    if case == 'seed':
        proof.interrupt_at(run, 'init', 'owner-durable')
        h.state = run.snapshot()
        excluded(h, h.state['cut'])
        h.open()
        return
    held = case == 'held'
    h.open(fault='manual' if held else 'after', kill=True, delayed=held)
    prior = h.state['cut']
    offset = len(b.mutation_events)
    if held:
        b.arm('stall')
    h.state = run.change(h.state, 'UPDATE orders SET amount=3 WHERE order_id=101;',
                         [('O', 101)], writer=h.writer)
    if held:
        b.wait()
        print('sales', file=h.child.stdin, flush=True)
        require(not select.select([h.child.stdout], [], [], .15)[0], 'early publication')
        proof.stop_at_idle(h.child, b, held_wal=True)
        run.reject('owner busy')
    else:
        hit(h, 'after')
    equal(run.slot_status()['confirmed'], prior)
    h.worker.close()
    if held:
        equal(b.active(), 1)
        run.reject('exclusion required', exclusive=False)
        equal(b.active(), 1)
        b.release('lose')
        run.drain()
        late = [e for e in b.mutation_events[offset:] if e['method'] == 'PUT' and '/wal/' in e['keys'][0]]
        equal(len(late), 1)
        require(late[0]['status'] == 200 and late[0]['after'][late[0]['keys'][0]] > 0,
                'missing late WAL')
        h.record('d_late', event_wal=late[0])
    excluded(h, prior)
    drain(h, inspect(h), 0)
    excluded(h, prior)
    offset = len(b.mutation_events)
    h.open(fault='redeliver')
    equal(base.line(h.child.stderr), f"HIT duplicate {h.state['cut']} {h.state['sequence']}")
    h.observe('duplicate')
    # The owner is the only fresh, nonempty WAL. The duplicate remains a read.
    durable = [e for e in b.mutation_events[offset:] if e['method'] == 'PUT'
               and '/wal/' in e['keys'][0] and e['request_bytes']]
    equal(len(durable), 1)
    h.record('d_duplicate', cut=h.state['cut'], sequence=h.state['sequence'], owner=durable[0]['keys'][0])


def amount(h, n, *, pending=False, inline=False, release=None):
    prior = h.state
    h.state = h.run.change(prior, f'UPDATE orders SET amount={3 if n % 2 else 2} WHERE order_id=101;',
                           [('O', 101)], writer=h.writer)
    if release:
        release.set()
    h.run.feedback(h.state['cut'])
    if inline:
        data = h.ask('ledger')['ledger']['data']
        equal([data['wal_rows'], data['batch_rows']], [h.n + 4, h.n + 6])
        # A pending extension reserved a terminal WAL, unused by inline cancellation.
        # Reconcile it with the next ordinary LIST before sampling the ledger.
        equal(h.ask('maintain')['cut'], h.state['cut'])
        h.observe('inline', debit=h.n + 4)
    else:
        h.observe('data', prior=prior, pending=pending)
    return h.state


def pressure(h):
    # The first compaction has not run. Stock GC has no low watermark, so
    # even old orphans stay charged until a fourth legitimate L0 is selected.
    b = h.run.bucket
    before = b.inventory()
    target = len(before) + SYNTHETIC + 1
    require(target < PREVENTIVE_OBJECTS, 'unexpected preexisting fixture debt')
    old, sentinel = proof.seed_inventory(h.run, target, sum(before.values()),
                                         time.time_ns() // 1_000_000, eligible_objects=SYNTHETIC)
    h.run.drain()
    excluded(h, h.state['cut'])
    equal(len(set(old)), SYNTHETIC)
    require(set(old) | {sentinel} == b.inventory_snapshot().keys() - before.keys(), 'bad pressure seed')
    return set(old), sentinel


def physical_denial(value):
    objects, size, suffix, funded = value['ledger']['budget']['pending_denial']
    require(value['build_admission'] and funded and SYNTHETIC <= objects < PREVENTIVE_OBJECTS
            and 0 <= size < 28 << 20 and suffix == 0, 'wrong refusal guard')


def refusal_boundary(h, op, status, seeded, *, before_gate=False):
    b = h.run.bucket
    old, sentinel = seeded
    before = b.inventory()
    require(old | {sentinel} <= before.keys(), 'missing pre-refusal pressure')
    refs = h.ask('references')
    equal(refs['gc']['compaction_low_watermark_ms'], 0)
    equal(len(refs['head']['l0']), 2 if op == 1 else 3)
    offset = len(b.mutation_events)
    cut = h.state['cut']
    command = f'build {op} 0 {cut}'
    if before_gate:
        physical_denial(h.ask('ledger'))
        hit(h, 'before-build', command)
    else:
        control(h, command, 'rejected')
        h.observe('refusal')
        physical_denial(h.ask('ledger'))
        equal(h.ask('status'), status)
    equal(h.run.slot_status()['confirmed'], cut)
    require(not any(e['method'] == 'PUT' and '/wal/' in e['keys'][0]
                    for e in b.mutation_events[offset:]), 'refused Build wrote WAL')
    h.record('d_refusal', cut=cut, op=op, status=status, before=before, refs=refs, before_gate=before_gate)
    return refs


def restore(h, op, seeded):
    old, sentinel = seeded
    refs, current = h.settle('restoration')
    cutoff = proof.gc_cutoff_ms(refs['gc'], time.time_ns() // 1_000_000)
    require(cutoff and refs['gc']['newest_l0_ms'] >= cutoff
            and refs['gc']['compaction_low_watermark_ms'] >= cutoff
            and all(proof.ulid_timestamp_ms(Path(k).stem) < cutoff for k in old),
            'no eligible compaction boundary')
    removed = {k for e in h.run.bucket.mutation_events if e['method'] in ('DELETE', 'MULTI_DELETE')
               and e['status'] in (200, 204) and e['outcome'] == 'response' and e['delivery'] == 'delivered'
               for k in e['keys'] if e['before'][k] is not None and e['after'][k] is None}
    require(old <= removed and old.isdisjoint(current) and sentinel in current, 'unreclaimed or unsafe GC')
    h.record('d_restored', cut=h.state['cut'], op=op, removed=sorted(old), sentinel=sentinel)
    activate(h, op)


def after_refusal(h):
    h.open()
    h.worker.close()
    excluded(h, h.state['cut'])
    seeded = pressure(h)
    h.open(fault='manual', kill=True)
    status = {'status': 'absent'}
    equal(h.ask('status'), status)
    interrupt_refusal(h, 1, status, seeded)


def interrupt_refusal(h, op, status, seeded):
    # First Build was cancelled by recovery in the before-gate arm. Its
    # terminal WAL remains part of exact drain verification.
    refs = refusal_boundary(h, op, status, seeded, before_gate=op == 2)
    equal(refs['inventory']['verified_suffix_files'], op - 1)
    equal(refs['recovery'], {'continuation': 'Low', 'ready_tail': 896})
    h.worker.close()
    excluded(h, h.state['cut'])
    drain(h, h.epoch, op - 1)
    excluded(h, h.state['cut'])
    h.open()
    cold = h.ask('status')
    equal({k: v for k, v in cold.items() if k != 'activation_work'},
          {k: v for k, v in status.items() if k != 'activation_work'})
    h.record('d_preserved', status=cold)
    restore(h, op, seeded)


def lifecycle(h, case):
    gate = case + '-durable' if case in ('build', 'activate', 'cancel', 'drop') else None
    h.open(fault=gate or 'manual', kill=case != 'pressure')
    start = now()
    initial = h.state
    cut = initial['cut']
    if case == 'build':
        hit(h, gate, f'build 1 0 {cut}')
    elif case in ('tail4', 'inline', 'cancel', 'activate', 'pressure'):
        control(h, f'build 1 0 {cut}', 'pending', h.n + 1)
        if case in ('tail4', 'inline'):
            for i in range(1, 5):
                amount(h, i, pending=True)
                equal(h.ask('status')['retained'], i)
            if case == 'inline':
                amount(h, 5, inline=True)
            else:
                control(h, 'verify 1', 'verified')
        elif case == 'cancel':
            hit(h, gate, 'cancel 1')
        elif case == 'activate':
            control(h, 'verify 1', 'verified')
            hit(h, gate, f'activate 1 {cut}')
            h.generation = 1
    else:
        activate(h, 1)
        if case == 'drop':
            hit(h, gate, f'drop 2 1 {cut}')
            h.generation = None
        elif case == 'rebuild':
            control(h, f'drop 2 1 {cut}', 'dropped', 1)
            activate(h, 3)
    h.worker.close()
    excluded(h, h.state['cut'])
    if case == 'pressure':
        seeded = pressure(h)
    pending = case in ('tail4', 'build')
    h.open(fault='before-build' if case == 'pressure' else 'manual', pending=pending,
           kill=case == 'pressure')
    status = h.ask('status')
    h.record('d_lifecycle', status=status, elapsed_ns=now() - start)
    op = 3 if case == 'rebuild' else 2 if case == 'drop' else 1
    expected = ('pending' if pending else 'active' if case in ('activate', 'rebuild')
                else 'dropped' if case == 'drop' else 'cancelled')
    reason = 'capacity' if case in ('pressure', 'inline') else 'operator' if case == 'cancel' else None
    equal([status['operation'], status['status'], status['reason'], status['retained']],
          [op, expected, reason, 4 if case == 'tail4' else 0])
    equal([status['start'], status['at']], [intent_boundary(initial), intent_boundary(h.state)])
    prior = {'generation': 1, 'plan': 'indexed'} if case == 'drop' else None
    active = {'generation': h.generation, 'plan': 'indexed'} if h.generation else None
    equal([status['parent'], status['active'], status['copied'], status['applied']], [prior, active, 0, 0])
    if pending:
        require(type(status['started_ms']) is int and status['started_ms'] > 0, 'lost deadline')
    else:
        equal(status['started_ms'], None)
    require(now() - start < 20 * SECOND, 'build deadline missed')
    if op > 1:
        control(h, f'activate 1 {cut}', 'rejected')
    if expected == 'active':
        control(h, f'activate {op} {cut}', 'active')
        control(h, f'activate {op} {cut - 1}', 'rejected')
    else:
        control(h, f"activate {op} {h.state['cut']}", 'rejected')
    if case == 'pressure':
        interrupt_refusal(h, 2, status, seeded)
    elif pending:
        activate(h, op, pending=True)
        require(now() - start < 20 * SECOND, 'build did not finish within deadline')
    elif not h.generation:
        activate(h, op + 1)


def physical(h, case):
    # With three selected L0s, the next flush adds the fourth. With no further
    # commits only the stock compactor can produce the second SST.
    b = h.run.bucket
    stall = case == 'stalled'
    h.open(kill=not stall, delayed=True)
    if case != 'flush':
        activate(h, 1)
        equal(h.ask('maintain')['cut'], h.state['cut'])
    h.update()
    before = h.ask('references')
    proof.check_id_highwater_sample(before)
    inputs = {k for k in proof.reference_keys(h.run, before) if '/compacted/' in k}
    equal(len(before['head']['l0']), 1 if case == 'flush' else 3)
    target = 1 if case == 'flush' else 2
    puts = []
    reached, release = threading.Event(), threading.Event()
    exchange = b._exchange

    def barrier(method, path, headers, body):
        result = exchange(method, path, headers, body)
        if method == 'PUT' and '/compacted/' in path and result and result[0] == 200:
            key = unquote(urlsplit(path).path).lstrip('/').partition('/')[2]
            puts.append(key)
            if len(puts) == target:
                reached.set()
                if stall:
                    require(release.wait(8), 'compaction hold exceeded heartbeat')
                elif case != 'selected':
                    require(b.discard.wait(12), 'SST reply held past shutdown')
                    return None
        return result

    b._exchange = barrier
    try:
        print('maintain', file=h.child.stdin, flush=True)
        require(reached.wait(8), 'missing stock SST output')
        output = puts[target - 1]
        require(output not in inputs and b.inventory()[output] > 0, 'missing fresh SST')
        h.record('d_sst', case=case, output=output, puts=puts, before=before)
        if case == 'flush':
            require(not select.select([h.child.stdout], [], [], 0)[0], 'premature flush reply')
        else:
            equal(h.ask()['cut'], h.state['cut'])
            inputs.add(puts[0])
            equal(len(inputs), 4)
            if case == 'selected':
                for _ in range(100):
                    if h.ask('ledger')['ledger']['last_compacted']:
                        break
                    time.sleep(.02)
            refs = h.ask('references')
            proof.check_id_highwater_sample(refs)
            selected = proof.reference_keys(h.run, dict(refs, protected=[]))
            current = b.inventory()
            require(inputs <= current.keys() and output in current, 'lost SST before comparison')
            if case == 'selected':
                require(output in selected and inputs.isdisjoint(selected), 'no selected replacement')
                proof.stop_at_idle(h.child, b)
                current = b.inventory()
                require(inputs <= current.keys(), 'inputs retired before selected crash')
            else:
                require(inputs <= selected and output not in selected, 'wrong preselection frontier')
            h.record('d_frontier', refs=refs, output=output, inventory=current)
            if stall:
                for i in range(1, 5):
                    stats = b.stats()
                    if stats['live_count'] >= PREVENTIVE_OBJECTS or stats['live_bytes'] >= PREVENTIVE_BYTES:
                        release.set()
                        h.record('d_released', offers_held=i - 1, pressure=stats)
                        raise AssertionError('pressure interrupted stalled compaction control')
                    amount(h, i + 1, release=release if i == 4 else None)
                h.record('d_released', offers_held=4)
        h.worker.close()
        h.run.drain()
    finally:
        release.set()
        b._exchange = exchange
    excluded(h, h.state['cut'])
    h.open()
    return output


def deliver(h, state, *, replay=False):
    c = h.client
    cursor = c.client.cursor
    end = c.unit(h.ask, state, start_token=c.ack_token)
    equal(cursor == end, replay)
    c.ack(h.ask)
    h.observe('ack', debit=1)


def lease_clock():
    # Same clock as the worker. The trace clock may have a different origin.
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)


def absolute_lease(periods):
    registration, first, second, expiry = periods
    for begin, end in periods:
        require(0 < begin <= end, 'invalid lease interval')
    for prior, current in zip(periods, periods[1:]):
        require(prior[1] <= current[0] and current[1] - prior[0] < 60 * SECOND,
                'ordinary lease lapse masks absolute expiry')
    require(expiry[0] - registration[1] >= 120 * SECOND, 'early absolute expiry')


def delivery(h, case):
    c, run = h.client, h.run
    delayed = case == 'renew-drop'
    h.open(fault='manual', kill=True, delayed=delayed)
    lower = lease_clock()
    h.rotate()
    periods = [[lower, lease_clock()]]
    initial = h.state
    registered_upper = now()
    states = []
    if delayed:
        _, offset, _ = _hold_control(run, proof, h.child, c, 'renew')
        proof.stop_at_idle(h.child, run.bucket, held_wal=True)
    elif case == 'absolute':
        # Limit online polling. The second lease covers the offline wait
        # and must still be valid through the post-resume check.
        for seconds in (35, 66):
            time.sleep(max(0, seconds - (now() - h.registered) / SECOND))
            lower = lease_clock()
            equal(c.mutate(h.ask, 'renew'), {'status': 'renewed'})
            periods.append([lower, lease_clock()])
            require(now() - h.registered < (seconds + 5) * SECOND, 'late renewal')
            h.observe('renew', debit=1)
    else:
        if case == 'lag3':
            pin = dict(status='protected', id=1, cut=initial['cut'], rows=initial['sales']['rows'])
            equal(h.ask('protect 1'), pin)
            h.observe('protect', debit=1)
            before = run.bucket.inventory()
            before_count = len(run.bucket.mutation_events)
            pin_started = now()
            equal(h.ask('begin'), {'ok': True})
        count = {'lag3': 3, 'lag4': 4, 'sink': 1}[case]
        for i in range(1, count + 1):
            states.append(amount(h, i))
            if i == 1 and case == 'lag3':
                equal(h.ask('maintain')['cut'], h.state['cut'])
                equal(h.ask('collect')['cut'], h.state['cut'])
                equal(h.ask('sales'), initial['sales'])
                equal(h.ask('end'), {'ok': True})
                equal(h.ask('protected 1'), pin)
                require(now() - pin_started < 2 * SECOND, 'reader pin expired')
                h.record('d_pin', pin=pin, current=h.state['cut'], before=before,
                         before_count=before_count, during=run.bucket.inventory(),
                         during_count=len(run.bucket.mutation_events), elapsed_ns=now() - pin_started)
        if case == 'sink':
            c.unit(h.ask, h.state)  # SQLite commits, the producer receives no Ack.
            require(c.client.cursor != c.ack_token, 'sink did not advance')
    h.record('d_client', case=case, first=initial['sequence'], carried=len(states),
             age_ns=now() - h.registered, request=c.request)
    h.worker.close()
    c.close()
    if delayed:
        _resolve_control(run, proof, 'renew', c, offset, 'drop')
        run.bucket.marker = None
    excluded(h, h.state['cut'])
    if case == 'absolute':
        time.sleep(max(0, 120.2 - (now() - registered_upper) / SECOND))
    h.open(lag=True)
    if case in ('lag4', 'absolute'):
        if case == 'lag4':
            require(now() - h.registered < 60 * SECOND, 'lease expiry masks lag')
        expired = dict(error='RS_CURSOR_EXPIRED', sqlstate='55000', last=initial['sequence'],
                       earliest=h.state['sequence'], resnapshot=True)
        lower = lease_clock()
        equal(c.status(h.ask), dict(expired, generation=c.generation, request=c.request))
        equal(c.pull(h.ask), expired)
        equal(c.mutate(h.ask, 'renew'), expired)
        if case == 'absolute':
            periods.append([lower, lease_clock()])
            absolute_lease(periods)
        h.record('d_expired', expired=expired, age_ns=now() - h.registered,
                 periods=periods if case == 'absolute' else None)
        time.sleep(max(0, 5.1 - (now() - registered_upper) / SECOND))
        old = c.generation
        h.registered = now()
        c.register(h.ask)
        stale = c.status(h.ask, generation=old)
        equal(stale, {'error': 'invalid identity'})
        h.record('d_reregister', started_ns=h.registered, generation=c.generation, request=c.request, stale=stale)
        c.unit(h.ask, h.state, snapshot=True)
        c.ack(h.ask)
        h.observe('resnapshot', debit=2)
    else:
        equal(c.status(h.ask), dict(status='Tail', generation=1, request=2, last=initial['sequence']))
        if delayed:
            # The held renewal never reached Silo. Retry the same request while
            # the original lease is still live. No late-renewal exception.
            require(now() - h.registered < 55 * SECOND, 'late renewal retry')
            equal(c.mutate(h.ask, 'renew'), {'status': 'renewed'})
            h.observe('renew', debit=1)
        for state in states:
            deliver(h, state, replay=case == 'sink')
        if case == 'lag3':
            restored = h.ask('protected 1')
            equal(restored, pin)
            released = h.ask('release 1')
            equal(released, {'status': 'released', 'id': 1})
            retired = h.ask('protected 1')
            equal(retired, {'error': 'RS_SNAPSHOT_EXPIRED'})
            h.record('d_release', restored=restored, released=released, retired=retired)
            h.observe('release', debit=1)
    h.check_delivery()


def replace_witness(h):
    # Move the only remaining North witness to a previously unmatched region.
    prior = h.state
    h.offers += 1
    start = now()
    h.state = h.run.change(prior, 'DELETE FROM orders WHERE order_id=101; '
                           'INSERT INTO orders VALUES (104,9,4);',
                           [('O', 101), ('O', 104)], writer=h.writer)
    xid = h.state['lineage']['receipt'][1]
    require(type(xid) is int and xid > 0, 'missing replacement identity')
    commit = int(h.run.sql(
        f"SELECT (extract(epoch from pg_xact_commit_timestamp('{xid}'::xid))*1000000000)::numeric(30,0)"))
    h.run.feedback(h.state['cut'])
    # Two images, two projections, two Sales keys and one head.
    data = h.ask('ledger')['ledger']['data']
    equal([data['wal_rows'], data['batch_rows']], [7, 7])
    h.observe('replace', debit=7)
    if h.client:
        deliver(h, h.state)
        h.check_delivery()
    h.debits += 7
    h.record('d_replace', started_ns=start, elapsed_ns=now() - start, cut=h.state['cut'],
             source_commit_unix_ns=commit, verified_unix_ns=time.time_ns())


def exercise(h, case):
    require(case in CASES and h.n in (32, 1024), 'unregistered interruption')
    equal(h.args.arm, 'delivery' if case in DELIVERY else 'ordinary')
    h.record('d_start', case=case, size=h.n)
    output = None
    if case == 'refusal':
        after_refusal(h)
    elif case in LIFECYCLE:
        lifecycle(h, case)
    elif case in OFFLINE:
        offline(h, case)
    elif case in PHYSICAL:
        output = physical(h, case)
    elif case in DELIVERY:
        delivery(h, case)
    else:
        committed(h, case)
    if h.generation is None:
        activate(h, 1)
    h.check_delivery()
    prior = h.state['sequence']
    h.record('d_ready', case=case, sequence=prior, cut=h.state['cut'], epoch=h.epoch)
    changes = [(101, 'customer_id=2'), (102, 'customer_id=2'), (101, 'customer_id=1')]
    for i in range(33):
        h.run.check_budget(20)
        h.rotate()
        if i == 3:
            replace_witness(h)
        else:
            change = changes[i] if i < 3 else (104, f'amount={2 + i % 2}')
            h.update(change)
        equal(h.state['sequence'], prior + i + 1)
        h.record('d_followup', index=i + 1, sequence=h.state['sequence'], cut=h.state['cut'],
                 generation=h.generation, delivery=h.client is not None)
    refs, current = h.settle('interruption')
    if output:
        require(output not in current or output in proof.reference_keys(h.run, refs),
                'unselected output not reclaimed')
        h.record('d_disposal', key=output, absent=output not in current)
    h.check_delivery()
    h.worker.close()
    excluded(h, h.state['cut'])
    h.run.drop(h.state['cut'])
    h.record('d_end', case=case, cut=h.state['cut'], sequence=h.state['sequence'])


def step(previous, state, index):
    """Check the post-crash source independently of generated SQL and reported row counts."""
    seq, cut, xid = boundary(state)
    equal([seq, state['source']], [previous['sequence'] + 1, previous['source']])
    require(cut > previous['cut'] and xid > 0, 'regressing transaction')
    equal([state['lineage'][k] for k in ('source', 'cut', 'sequence', 'floor', 'mapping', 'gap', 'gaps')],
          [state['source'], cut, seq, cut, 1, None, []])
    before = previous['lineage']['images']
    images = list(before)
    if index == 4:
        del images[-3]
        images.append({'O': [104, 9, 400]})
        keys = [('O', 101), ('O', 104)]
    else:
        key = 102 if index == 2 else 101 if index < 4 else 104
        customer = 2 if index <= 2 else 1 if index == 3 else 9
        pos = key - (104 if index < 4 else 105)
        cents = before[pos]['O'][2] if index < 4 else 200 if index % 2 else 300
        images[pos] = {'O': [key, customer, cents]}
        keys = [('O', key)]
    equal(state['lineage']['images'], images)
    equal(state['lineage']['receipt'], [cut, xid, proof.receipt(before, images, keys)])
    changed = sales(previous).keys() ^ sales(state).keys()
    count = 1 + 2 * len(keys) + len({r[0] for r in changed})
    return count, 3 + len(keys) + len(changed)


def barriers(case):
    if case in ('seed', 'owner', 'fence'):
        return ['fault_gate', 'interrupted_inventory']
    if case in ('after', 'held'):
        gate = ['ms148_d_hit'] if case == 'after' else [
            'ms140_held_stop', 'rejected', 'rejected', 'ms148_d_late']
        return gate + ['ms148_d_inspection', 'drain_result', 'ms148_d_duplicate']
    if case in LIFECYCLE:
        gate = ['ms148_d_hit'] if case in ('build', 'activate', 'cancel', 'drop') else []
        if case == 'pressure':
            return ['ms148_d_lifecycle', 'ms148_d_hit', 'ms148_d_refusal',
                    'drain_result', 'ms148_d_preserved', 'ms148_d_restored']
        return gate + ['ms148_d_lifecycle']
    if case == 'refusal':
        return ['ms148_d_refusal', 'drain_result', 'ms148_d_preserved', 'ms148_d_restored']
    if case in PHYSICAL:
        return (['ms148_d_sst'] + ([] if case == 'flush' else ['ms148_d_frontier'])
                + (['ms148_d_released'] if case == 'stalled' else []))
    if case == 'drain':
        return ['ms148_d_inspection', 'drain_fault_gate', 'drain_result']
    if case == 'dependency':
        return ['rejected', 'ms148_d_denied']
    before = {'renew-drop': ['ms140_fault_hit', 'ms140_held_stop'], 'lag3': ['ms148_d_pin']}
    after = {'renew-drop': ['ms140_fault_resolved'], 'lag4': ['ms148_d_expired'],
             'absolute': ['ms148_d_expired']}
    return before.get(case, []) + ['ms148_d_client'] + after.get(case, [])


def verify_barriers(case, observed, exits):
    equal(observed, barriers(case))
    # reject() consumes stderr itself. Only the deliberately killed workers
    # leave diagnostics for the fixture's ms140_exit observer.
    equal(exits, [] if case in ('dependency', 'stalled') else [-9])


def timeline(case):
    """Exact evidence order through restored service, including cold boundaries."""
    init = 'start slot_initial oracle feedback opened :init '
    resume = 'start feedback opened :resume '
    end = 'child_high_water ms140_store_close '
    stop = 'ms140_exit ' + end
    close = stop + 'd_quiescent '
    inspect = 'start ' + end + 'd_inspection '
    drain = 'start drain_result ' + end + 'drain_inventory d_quiescent '
    verify = 'd_control d_control :activate '
    build = 'd_control :build ' + verify
    data = 'oracle feedback :data '
    if case in DELIVERY:
        grant = 'registered-control apply acked :register current registered '
        before = {'lag3': ':protect ' + data + 'd_pin ' + data * 2,
                  'lag4': data * 4, 'sink': data + 'apply ',
                  'absolute': 'renewed :renew ' * 2,
                  'renew-drop': 'ms140_fault_hit ms140_held_stop '}[case]
        resolve = 'ms140_fault_resolved ' if case == 'renew-drop' else ''
        expired = 'RS_CURSOR_EXPIRED d_expired registered-control d_reregister apply acked :resnapshot '
        replay = {'lag3': 'apply acked :ack ' * 3 + 'd_release :release ', 'sink': 'apply acked :ack ',
                  'renew-drop': 'renewed :renew ', 'lag4': expired, 'absolute': expired}[case]
        return (init + grant + before + 'd_client ' + stop + resolve + 'd_quiescent ' + resume
                + replay + 'current ' + build + 'current ').split()
    if case in PHYSICAL:
        prior = '' if case == 'flush' else build
        frontier = '' if case == 'flush' else 'd_frontier '
        finish = data * 4 + 'd_released ' + end + 'd_quiescent ' if case == 'stalled' else close
        return (init + prior + 'offer ' + data + 'verified d_sst ' + frontier + finish + resume
                + ('' if prior else build)).split()
    if case in ('held', 'after'):
        reject = 'start child_high_water rejected '
        held = 'ms140_held_stop ' + reject + 'ms140_exit child_high_water ' + reject
        gate = held + 'ms140_store_close d_late ' if case == 'held' else 'd_hit ' + stop
        return (init + 'oracle ' + gate + 'd_quiescent ' + inspect + drain + resume
                + ':duplicate d_duplicate ' + build).split()
    owner = 'start fault_gate ' + stop + 'interrupted_inventory '
    if case == 'seed':
        return (owner + 'slot_initial oracle d_quiescent ' + resume + build).split()
    if case in OFFLINE:
        gap = {'dependency': 'start child_high_water rejected ms140_store_close d_denied d_quiescent ',
               'drain': inspect + 'start drain_fault_gate ' + stop + 'drain_inventory ' + drain,
               'owner': owner + drain, 'fence': owner + 'd_quiescent '}[case]
        return (init + end + 'd_quiescent d_offline ' + gap + resume + build).split()
    if case in ('refusal', 'pressure'):
        pending = 'd_control :build ' if case == 'pressure' else ''
        refused = 'd_lifecycle d_control d_hit ' if pending else 'd_control :refusal '
        return (init + pending + end + 'd_quiescent physical_inventory_seed ms140_store_close d_quiescent '
                + resume + refused + 'd_refusal ' + close + drain + resume
                + 'd_preserved flush settled :settled d_restored ' + build).split()
    first = 'd_control :build '
    before = {'build': 'd_hit ', 'tail4': first + data * 4 + 'd_control ',
              'inline': first + data * 4 + 'oracle feedback :inline ',
              'cancel': first + 'd_hit ', 'activate': first + 'd_control d_hit ',
              'drop': build + 'd_hit ', 'rebuild': build + 'd_control :drop ' + build}[case]
    after = {'build': verify, 'tail4': verify, 'activate': 'd_control ',
             'rebuild': 'd_control d_control ', 'drop': 'd_control ' + build}.get(case, build)
    return (init + before + close + resume + 'd_lifecycle d_control ' + after).split()


def prefix(case):
    return [event[1:] for event in timeline(case) if event.startswith(':')]


def commit_clock(result):
    commit, checked = result['source_commit_unix_ns'], result['verified_unix_ns']
    require(0 < commit and -100_000_000 <= checked - commit <= result['elapsed_ns'] + 100_000_000,
            'invalid PostgreSQL commit interval')


def timed_update(offer, oracle_ns, feedback_ns, read_ns, result):
    started = offer['started_ns']
    equal(offer['due_ns'], None)
    require(started <= offer['ns'] <= oracle_ns <= started + result['capture_ns']
            <= feedback_ns <= started + result['feedback_ns'] <= read_ns
            <= started + result['read_ns'] <= result['done_ns'] <= result['ns'],
            'invalid transaction timing')
    equal(started + result['elapsed_ns'], result['done_ns'])
    equal(result['continuation_ns'], None)
    commit_clock(result)


def commands(case, first, last):
    def cycle(op, cut):
        return [(f'build {op} 0 {cut}', 'pending'), (f'verify {op}', 'verified'),
                (f'activate {op} {cut}', 'active')]

    create = cycle(1, first)
    if case == 'refusal':
        return [(f'build 1 0 {first}', 'rejected')] + create
    if case in PHYSICAL and case != 'flush':
        return create
    if case not in LIFECYCLE:
        return cycle(1, last)
    if case in ('activate', 'rebuild'):
        op = 1 if case == 'activate' else 3
        before = create[:2] if op == 1 else create + [(f'drop 2 1 {first}', 'dropped')] + cycle(3, first)
        if op > 1:
            before.append((f'activate 1 {first}', 'rejected'))
        return before + [(f'activate {op} {first}', 'active'), (f'activate {op} {first - 1}', 'rejected')]
    if case == 'drop':
        cold = [(f'activate 1 {first}', 'rejected'), (f'activate 2 {first}', 'rejected')]
        return create + cold + cycle(3, first)
    if case == 'pressure':
        return create[:1] + [(f'activate 1 {first}', 'rejected')] + cycle(2, first)
    stale = [(f'activate 1 {last}', 'rejected')]
    if case in ('tail4', 'build'):
        return (create[:2] if case == 'tail4' else []) + stale + cycle(1, last)[1:]
    return create[:1] + stale + cycle(2, last)


def schedule(case):
    """Worker starts, listener drains and post-death slot checks in exact order."""
    gate = 'manual' if case in LIFECYCLE + DELIVERY or case == 'held' else None
    if case in ('activate', 'drop', 'cancel', 'build'):
        gate = case + '-durable'
    first = ('init', {'seed':'owner-durable', 'after':'after'}.get(case, gate))
    resume, drain = ('resume', None), ('drain', None)
    inspect = ('inspect-stale', None)
    closed = ['close', 'excluded']
    rows = [first]
    if case == 'held':
        rows += [resume, resume]  # Guard refusals. Neither has a sender.
    rows += closed
    if case in ('after', 'held'):
        return rows + [inspect, 'close', drain] + closed + [('resume', 'redeliver')]
    if case == 'drain':
        rows += [inspect, 'close', ('drain', 'drain-owner-before-flush'), 'close', drain] + closed
    if case == 'dependency':
        rows += [resume] + closed
    if case == 'owner':
        rows += [('resume', 'owner-durable'), 'close', drain] + closed
    if case == 'fence':
        rows += [('resume', 'owner-before-write')] + closed
    if case in ('pressure', 'refusal'):
        rows += closed  # End synthetic injection under exclusion.
        return rows + [('resume', 'before-build' if case == 'pressure' else 'manual')] + closed + [drain] + closed + [resume]
    return rows + [('resume', 'manual' if case in LIFECYCLE else None)]


def quiescent(row, cut, listing):
    equal([row['slot_name'], row['slot']['active'], row['slot']['confirmed'], row['inventory']],
          ['wfslot', False, cut, listing])
    require(not any(row['stats'][k] for k in ('failed_deletes', 'containment_stops',
                 'operations_inflight', 'wire_handler_iterations', 'transport_failure_total')),
            'takeover before exclusion')


def check_hit(case, cut, event):
    command = {'build': f'build 1 0 {cut}', 'cancel': 'cancel 1', 'activate': f'activate 1 {cut}',
               'drop': f'drop 2 1 {cut}', 'pressure': f'build 2 0 {cut}', 'after': None}[case]
    site = {'pressure': 'before-build', 'after': 'after'}.get(case, case + '-durable')
    equal([event['site'], event['command']], [site, command])


def recovered_intent(case, status, starts):
    op = {'drop': 2, 'rebuild': 3}.get(case, 1)
    parent = dict(generation=1, plan='indexed') if case == 'drop' else None
    active = dict(generation=op, plan='indexed') if case in ('activate', 'rebuild') else None
    equal([status['operation'], status['parent'], status['active']], [op, parent, active])
    if status['status'] == 'pending':
        started = status['started_ms']
        require(type(started) is int and started > 0, 'missing pending deadline')
        equal(started, starts.setdefault(op, started))
    else:
        equal(status['started_ms'], None)


def cold_runs(case, output, compacted):
    # db.rs records the verified manifest's sorted runs, never its L0s.
    # The offline histories have at most three L0s before writable reopen.
    if case == 'selected':
        equal(compacted, [Path(output).stem])
    elif case in OFFLINE + ('seed', 'after', 'held', 'flush', 'output'):
        equal(compacted, [])


def physical_evidence(case, run, sst, frontier, close, verified_ns, death, fourth):
    # The barrier sees the upstream success before the proxy completes
    # the request. A key in a later LIST alone does not date the write.
    prior, output, puts = sst['before'], sst['output'], sst['puts']
    equal([sst['case'], len(puts)], [case, 1 if case == 'flush' else 2])
    equal(puts[-1], output)
    equal([len(prior['head']['l0']), prior['head']['compacted'], prior['protected']],
          [1 if case == 'flush' else 3, [], []])
    prefix = f"ms147-v1/{run.bucket.name}/compacted/"
    prior_keys = proof.reference_keys(run, prior)
    inputs = {k for k in prior_keys if k.startswith(prefix)}
    require(len(inputs) == len(prior['head']['l0']) and inputs.isdisjoint(puts)
            and len(set(puts)) == len(puts), 'wrong predecessor SSTs')
    manifest, = prior_keys - inputs
    inputs.update(puts[:-1])
    keys = inputs | {output}
    writes = {}
    for m in close['mutations']:
        if m['method'] != 'PUT' or m['keys'][0] not in keys:
            continue
        key, = m['keys']
        require(key not in writes and key.startswith(prefix) and m['status'] == 200
                and m['request_bytes'] > 0 and m['before'][key] is None
                and m['after'][key] == m['request_bytes'], 'invalid SST PUT')
        writes[key] = m
    equal(sorted(writes), sorted(keys))
    target = writes[output]
    start, end = target['started_ns'], target['ended_ns']
    first = writes[puts[0]]['started_ns']
    require(any(m['method'] == 'PUT' and m['keys'] == [manifest] and m['status'] == 200
                and m['ended_ns'] <= first for m in close['mutations']), 'missing pre-flush manifest')
    require(verified_ns <= first <= start <= sst['ns']
            and all(writes[k]['ended_ns'] <= start for k in inputs)
            and all(writes[k]['ended_ns'] <= first for k in inputs.intersection(prior_keys)),
            'SST write outside flush')
    if case in ('flush', 'output'):
        require(sst['ns'] <= death <= end, 'SST reply released before death')
        equal([target['outcome'], target['delivery']], ['ambiguous', 'unobserved'])
    else:
        equal([target['outcome'], target['delivery']], ['response', 'delivered'])
    if case != 'flush':
        refs = frontier['refs']
        head = refs['head']
        require(proof.reference_keys(run, refs) <= frontier['inventory'].keys(),
                'missing referenced manifest or SST')
        # The fourth L0 and its replacement both require a new immutable manifest.
        selected_at = end if case == 'selected' else writes[puts[0]]['ended_ns']
        key = str(Path(manifest).with_name(f"{head['id']:020}.manifest"))
        require(head['id'] > prior['head']['id'] and any(
            m['method'] == 'PUT' and m['keys'] == [key] and m['status'] == 200
            and m['outcome'] == 'response' and m['delivery'] == 'delivered'
            and selected_at <= m['started_ns'] <= m['ended_ns'] <= frontier['ns']
            and m['request_bytes'] == frontier['inventory'][key]
            for m in close['mutations']), 'missing frontier publication')
        equal(frontier['output'], output)
        if case == 'selected':
            runs = head['compacted']
            equal([head['l0'], len(runs)], [[], 1])
            equal([runs[0]['id'], [v['sst']['id'] for v in runs[0]['sst_views']]],
                  [0, [Path(output).stem]])
            require(end <= frontier['ns'] <= death, 'unconfirmed selection')
        else:
            equal([len(head['l0']), head['compacted']], [4, []])
            equal(sorted(prefix + v['sst']['id'] + '.sst' for v in head['l0']), sorted(inputs))
            if case == 'stalled':
                require(frontier['ns'] < fourth <= end, 'early compaction release')
            else:
                require(frontier['ns'] <= death, 'late frontier')
        for key in keys:
            equal(frontier['inventory'].get(key), writes[key]['request_bytes'])
    if case != 'stalled':
        for key in keys:
            equal(close['inventory'].get(key), writes[key]['request_bytes'])


def replay(events, case, size, registration):
    """The short fixture's exceptional prefix, then the ordinary strict continuation grammar."""
    from native_ms148_reduce import (PG_SETTINGS, SQL, Replay, check_age, check_clock,
                                     check_registration, raw_results, results)
    from native_ms140_costs import confirmed

    require(case in CASES and size in (32, 1024), 'unknown schedule')
    arm = 'delivery' if case in DELIVERY else 'ordinary'
    events = iter(events)
    expected = {key for c in CASES for key in barriers(c)}
    if case == 'owner':
        expected.remove('drain_result')  # Standalone Low drains checked below.
    observed, exits, kinds, opened, applies, denials = [], [], [], [], [], []
    client = request = epoch = offers = debits = workers = 0
    generation = state = output = stats = None
    controls, app, starts, wal, expected_wal = [], [], [], [], []
    obsolete, deleted = set(), set()
    pressure_settle = []
    listing = {}
    startup = compacted = duplicate = None
    last_wal = previous_ns = 0
    slot = None
    ready = None
    excluded_at = 0
    remaining = 8192 - size - 7
    price = mutations = ambiguous = drained = resumes = 0
    held = []
    probe = Replay([{}])
    cold, inspections = [], []
    death = None
    sampled = epochs_closed = 0
    ordered = []
    order = timeline(case)
    registered_ns = None
    renewals = []
    pin_wals = set()
    pin_result = frontier = fourth = None
    build_starts = {}
    last_ns = 0

    def high_water(e):
        nonlocal sampled
        rss = e['cumulative_peak_rss_bytes']
        cpu = e['cumulative_child_cpu_seconds']
        sampled += 1
        require(sampled <= workers and 0 < rss <= 384 << 20 and probe.rss <= rss
                and probe.cpu <= cpu < 10**9, 'worker resource evidence')
        probe.rss, probe.cpu = rss, cpu

    def reconcile(row):
        # D includes a dropped renewal and PUTs that reached storage but
        # lost their reply. Reconstruct those effects before each LIST.
        inventory = probe.inventory
        probe.reconcile()
        winners = {}
        for m in row['mutations']:
            require(probe.last_started <= m['started_ns'] <= m['ended_ns'] <= row['ns'],
                    'mutation outside worker lifetime')
            probe.last_started = m['started_ns']
            if m['method'] == 'PUT' and confirmed(m):
                key, = m['keys']
                if '/manifest/' in key or '/compactions/' in key:
                    require(key not in winners, 'duplicate immutable metadata')
                    winners[key] = m
        for m in sorted(row['mutations'], key=lambda e: e['ended_ns']):
            probe.last_mutation = m['ended_ns']
            keys = m['keys']
            probe.mutations[m['method']] += 1
            before = {k: inventory.get(k) for k in keys}
            if m['method'] == 'PUT':
                key, = keys
                if m['status'] == 412:
                    require('/manifest/' in key or '/compactions/' in key, 'unexpected conflict')
                    winner = winners.get(key)
                    if winner and winner['started_ns'] <= m['ended_ns'] and winner['ended_ns'] >= m['started_ns']:
                        require(all(m[k] in ({key:None}, {key:winner['request_bytes']})
                                    for k in ('before', 'after')), 'inconsistent conflict')
                    else:
                        require(key in inventory and m['before'] == m['after'] == before, 'missing winner')
                else:
                    equal(m['before'], before)
                    if m['outcome'] == 'not_sent':
                        require(key not in inventory, 'renewal unexpectedly durable')
                    else:
                        require(m['status'] == 200 and 0 <= m['request_bytes'] <= 2 << 20, 'invalid PUT')
                        inventory[key] = m['request_bytes']
                    equal(m['after'], {key:inventory.get(key)})
            else:
                equal(m['before'], before)
                for key in keys:
                    inventory.pop(key, None)
            probe.reconcile()
        require(not probe.checkpoints, 'settlement mutation count')
        equal(inventory, row['inventory'])
        probe.last_started = row['ns']

    def close(row, tail=None):
        nonlocal price, mutations, ambiguous, stats, listing, last_wal, epochs_closed
        listing = row['inventory']
        namespace = f"ms147-v1/{run.bucket.name}/"
        require(all(k.startswith(namespace) and type(n) is int and n >= 0 for k, n in listing.items()),
                'foreign inventory')
        equal(row['truncated'], False)
        if epochs_closed < len(probe.resources):
            # Only worker epochs with ledger observations have a lower
            # bound. Shutdown and a withheld reply can add physical writes.
            epochs_closed += 1
            equal(epochs_closed, len(probe.resources))
            charged = probe.resources[-1]['budget']
            puts = [m for m in row['mutations'] if m['method'] == 'PUT']
            for field, writes in [('dispatched', puts), ('confirmed', [m for m in puts if confirmed(m)])]:
                count, size = charged[field]
                require(count <= len(writes) and size <= sum(m['request_bytes'] for m in writes),
                        'storage charges exceed worker writes')
            # The last sampled ledger must cover every durable WAL through
            # that sample, excluding a fault injected afterwards.
            logged = [m['request_bytes'] for m in puts if confirmed(m) and '/wal/' in m['keys'][0]
                      and m['request_bytes'] and m['ended_ns'] <= last_sample_ns]
            require(charged['confirmed'][0] >= len(logged) and charged['confirmed'][1] >= sum(logged),
                    'missing WAL charges')
            require(charged['attempts'] <= row['stats']['requests'] - (stats['requests'] if stats else 0),
                    'attempts exceed worker requests')
        prior = stats['request_budget'] if stats else {}
        stats = row['stats']
        budget = stats['request_budget']
        require(all(type(budget[k]) is int and budget[k] >= prior.get(k, 0)
                    for k in ('product', 'control', 'cleanup', 'total'))
                and budget['total'] == budget['product'] + budget['control']
                and budget['control'] - budget['cleanup'] >= prior.get('control', 0) - prior.get('cleanup', 0)
                and not any(budget[k] for k in ('refused', 'product_stopped', 'control_stopped')),
                'request conservation')
        equal(stats['requests'], sum(v['requests'] for v in stats['operations'].values()))
        require(not any(stats[k] for k in ('transport_failure_total', 'containment_stops',
                                           'operations_inflight', 'failed_deletes'))
                and stats['live_count'] <= stats['peak_count'] < 768
                and stats['live_bytes'] <= stats['peak_bytes'] < 48 << 20, 'store accounting')
        equal([stats['live_count'], stats['live_bytes']],
              [len(row['inventory']), sum(row['inventory'].values())])
        for e in row['mutations']:
            mutations += 1
            keys = e['keys']
            require(e['method'] in ('PUT', 'DELETE', 'MULTI_DELETE') and keys
                    and all(k.startswith(namespace) for k in keys), 'foreign mutation')
            price += 512 + sum(256 + 3 * len(k.encode()) for k in keys)
            require(e['started_ns'] <= e['ended_ns'], 'unresolved mutation')
            if e['outcome'] != 'response' or e['delivery'] != 'delivered':
                ambiguous += 1
                key, = keys
                equal([e['method'], e['delivery']], ['PUT', 'unobserved'])
                if case == 'renew-drop':
                    equal([key, e['marker'], e['outcome'], e['status'], e['after'][key]],
                          [renew_key, True, 'not_sent', None, None])
                else:
                    equal([e['outcome'], e['status'], e['after'][key]],
                          ['ambiguous', 200, e['request_bytes']])
                    require(key == output if case in PHYSICAL else '/wal/' in key, 'wrong held PUT')
            if e['method'] in ('DELETE', 'MULTI_DELETE'):
                deleted.update(k for k in keys if e['before'][k] is not None)
                require(confirmed(e) and all(e['after'][k] is None and k not in row['inventory']
                                             for k in keys), 'unretired deletion')
            if e['method'] != 'PUT' or '/wal/' not in keys[0] or not e['request_bytes']:
                continue
            if e['outcome'] == 'not_sent':
                continue
            key, = keys
            wal_id = int(Path(key).stem)
            require((confirmed(e) or case == 'held' and e['outcome'] == 'ambiguous')
                    and e['status'] == 200 and wal_id > last_wal and e['before'][key] is None
                    and e['after'][key] == e['request_bytes'] <= 1 << 20,
                    'unconfirmed or repeated WAL')
            last_wal = wal_id
            if tail and duplicate and e['started_ns'] < ready['ns'] and e['ended_ns'] <= duplicate['ns']:
                equal(duplicate['owner'], key)
            if tail and e['started_ns'] >= ready['ns']:
                require(tail.wal, 'extra continuation WAL')
                start, end = tail.wal.popleft()
                require(start <= e['started_ns'] <= e['ended_ns'] <= end, 'mistimed continuation WAL')
            else:
                wal.append(e)
        if tail:
            probe.checkpoints.extend(tail.checkpoints)
            tail.checkpoints.clear()
        reconcile(row)
        require(mutations <= stats['requests'] <= budget['product'], 'unmetered operation')
        for method in ('PUT', 'DELETE', 'MULTI_DELETE'):
            equal(probe.mutations[method], stats['operations'].get(method, {}).get('requests', 0))

    headers = []
    feedbacks = registered = 0
    states = {}
    for event_number, e in enumerate(events):
        require(event_number < 8192, 'oversized interruption prefix')
        name = e['event']
        if name in expected:
            observed.append(name)
        prior_ns, last_ns = last_ns, e.get('ns', -1)
        require(prior_ns <= last_ns, 'time reversal')
        if name == 'ms148_observed':
            ordered.append(':' + e['kind'])
        elif name.startswith('ms148_') and name not in (
                'ms148_start', 'ms148_d_start', 'ms148_collection', 'ms148_d_ready'):
            ordered.append(name[6:])
        elif name == 'ms140_fault_applied':
            ordered.append('apply')
        elif name == 'ms140_fault_control':
            ordered.append('registered-control' if e['outcome'] == 'registered' else e['outcome'])
        elif name.startswith('ms140_fault_') or name in expected or name in (
                'start', 'slot_initial', 'oracle', 'feedback', 'ms140_exit', 'child_high_water',
                'ms140_store_close', 'physical_inventory_seed', 'drain_result', 'drain_inventory', 'dropped',
                'silo_teardown', 'silo_stop', 'silo_network_teardown', 'cleanup_verified'):
            ordered.append(name)
        require(len(ordered) <= len(order) and (not ordered or ordered[-1] == order[len(ordered) - 1]),
                'out-of-order prefix event: ' + name)
        if name.startswith('ms148_') and name != 'ms148_start':
            if name == 'ms148_offer':
                offers += 1
            if name == 'ms148_verified':
                debits += 4
            equal([e['offers'], e['debits'], e['window'], e['services']], [offers, debits, 1, 0])
        if (name in ('ms148_d_late', 'ms148_d_inspection') or name == 'ms148_d_hit' and case != 'pressure'
                or name == 'fault_gate' and e['fault'] == 'owner-durable'):
            expected_wal.append((previous_ns, e['ns']))
            previous_ns = e['ns']
        if name in ('fixture_start', 'ms140_clock', 'ms140_store_open', 'ms140_commit_clock',
                    'fixture_pin', 'ms148_start', 'ms148_d_start'):
            require(not ordered, 'late fixture header')
            headers.append(name)
        if name == 'fixture_start':
            fixture = e
        elif name == 'ms140_clock':
            check_clock(e)
            scenario_ns = e['ns']
        elif name == 'ms140_store_open':
            equal(e['inventory'], {})
        elif name == 'ms140_commit_clock':
            equal(e['enabled'], True)
        elif name == 'fixture_pin':
            pin = e
            run = SimpleNamespace(case='ms140', ms147=True, bucket=SimpleNamespace(name=pin['bucket']))
            equal([e['source_revision'], e['binary_sha256'], e['postgresql_version'],
                   e['postgresql_settings_sha256'], e['silo_image'], e['starting_inventory'],
                   e['max_requests'], e['max_workers'], e['max_seconds']],
                  [fixture['revision'], fixture['binary_sha256'], '180007',
                   PG_SETTINGS, proof.SILO_IMAGE, {}, 16504 if case == 'absolute' else 8192,
                   20, 300 if case == 'absolute' else 180])
        elif name == 'ms148_start':
            spec = e
            previous_ns = e['ns']
            check_registration(registration, fixture, pin, spec)
            equal(e.get('control'), None)
            equal([e['interrupt'], e['size'], e['arm'], e['query'], e['namespace'], e['bucket'],
                   e['prefix'], e['uninterrupted']],
                  [case, size, arm, SQL[3], 'ms147-v1', pin['bucket'], None, False])
        elif name == 'ms148_d_start':
            equal([e['case'], e['size']], [case, size])
        elif name == 'start':
            worker_ns = e['ns']
            workers += 1
            equal(e['worker'], workers)
            starts.append((e['mode'], e['fault']))
            if case == 'held' and workers in (2, 3):
                # Neither denied takeover owns a WAL. The preceding update
                # stays in flight across both launches and predecessor death.
                held.append(('launch', e['ns']))
            elif e['mode'] in ('init', 'resume', 'inspect-stale'):
                previous_ns = e['ns']
            before_worker = listing
            prior_operations = stats['operations'] if stats else {}
            if e['mode'] == 'drain':
                drain_fault = e['fault']
                watermark = max([last_wal] + [int(Path(k).stem) for k in listing if '/wal/' in k])
        elif name == 'slot_initial':
            require(slot is None, 'repeated initial slot')
            slot = e
        elif name == 'rejected':
            equal(e['mode'], 'resume')
            denials.append(e['reason'])
            if case == 'held':
                held.append(('denied', e['ns']))
        elif name == 'ms140_exit':
            mode = ('resume' if case in ('owner', 'fence', 'pressure', 'refusal') else
                    'drain' if case == 'drain' else 'init')
            # The fixture reports the cumulative launch count at death.
            # For a held WAL this includes the first denied takeover.
            equal([e['mode'], e['worker'], e['guard']], [mode, workers, None])
            exits.append(e['code'])
            death = e['ns']
            if case == 'held':
                held.append(('exit', death))
        elif name == 'child_high_water':
            high_water(e)
        elif name == 'ms140_held_stop':
            equal([e['handlers'], e['operations'], e['requests']], [1, 1, e['before']])
            if case == 'held':
                held.append(('paused', e['ns']))
        elif name == 'ms148_d_late':
            late = e['event_wal']
            equal([kind for kind, _ in held], ['paused', 'launch', 'denied', 'exit', 'launch', 'denied'])
            equal(late, wal[-1])
            require(late['outcome'] == 'ambiguous'
                    and late['started_ns'] <= held[0][1] < held[-1][1] <= late['ended_ns'] <= e['ns'],
                    'WAL did not span both denials')
        elif name == 'ms148_d_inspection':
            equal([e['cut'], e['epoch']], [state['cut'], workers - len(denials)])
            require(close_ns - worker_ns <= e['elapsed_ns'] <= min(20 * SECOND, e['ns'] - excluded_at),
                    'inspection deadline')
            inspections.append(e['elapsed_ns'])
        elif name == 'ms140_store_close':
            close_ns = e['ns']
            if workers == 1 and case in PHYSICAL:
                physical_evidence(case, run, sst, frontier, e, verified_ns, death, fourth)
            starts.append('close')
            close(e)
        elif name == 'ms148_d_quiescent':
            starts.append('excluded')
            cut = states[1]['cut'] if case in ('after', 'held') else state['cut']
            quiescent(e, cut, listing)
            excluded_at = e['ns']
        elif name == 'ms148_d_hit':
            check_hit(case, state['cut'], e)
            generation = 1 if case == 'activate' else None
        elif name == 'fault_gate':
            equal(e['fault'], 'owner-before-write' if case == 'fence' else 'owner-durable')
            before = None if case == 'seed' else 1
            after = None if case == 'seed' else 2
            equal([e['mode'], e['manifest_epoch_before'], e['manifest_epoch_after']],
                  ['init' if case == 'seed' else 'resume', before, after])
            # quiet_diagnostics stores only a digest and HIT sites.
            raw = f"OWNER_EPOCH {1 if case == 'seed' else 2}\nHIT {e['fault']}".encode()
            equal([e['sites'], e['bytes'], e['digest']],
                  [[e['fault']], len(raw), hashlib.sha256(raw).hexdigest()])
            require('lines' not in e, 'unredacted worker diagnostics')
            equal(e['object_failure_total'], len(e['object_failures']))
            require(all(f.get('status') in (404, 412) for f in e['object_failures']),
                    'unexplained gate failure')
            gate = e
        elif name in ('interrupted_inventory', 'drain_inventory'):
            equal([e['before'], e['after'], e['live'], e['peak'], e['operations'], e['failed_deletes'],
                   e['transport_failures']],
                  [before_worker, listing, [stats['live_count'], stats['live_bytes']],
                   [stats['peak_count'], stats['peak_bytes']], stats['operations'], 0, {}])
            if name == 'interrupted_inventory':
                protected = [] if case == 'seed' else sorted(proof.reference_keys(run, refs))
                equal([e['mode'], e['fault'], e['prior_operations'], e['protected']],
                      [gate['mode'], gate['fault'], prior_operations, protected])
                require(set(protected) <= listing.keys(), 'lost interrupted reference')
            else:
                equal([e['fault'], e['interrupted_inventory'], e['protected']], [drain_fault, listing, []])
                if drain_fault:
                    last = max(int(Path(k).stem) for k in before_worker if '/manifest/' in k)
                    fresh = f'ms147-v1/{run.bucket.name}/manifest/{last+1:020}.manifest'
                    equal(e['new_objects'], {fresh: listing[fresh]})
                    equal(listing, {**before_worker, **e['new_objects']})
                else:
                    equal(e['new_objects'], None)
        elif name == 'drain_fault_gate':
            equal([e['sites'], e['files'], e['manifest_epoch'], e['verified_epoch'],
                   e['post_open_epoch'], e['continuation'], e['ready_tail']],
                  [['drain-owner-before-flush'], 0, 2, 2, 3, 'Low', 896])
            equal([e['after'], e['through']], [watermark, watermark])
        elif name == 'drain_result':
            drained += 1
            files = {'owner': 2, 'pressure': 1}.get(case, 0)
            # The interrupted drain advances the manifest only. The
            # original verified owner remains authoritative until flush.
            prior_manifest = 3 if case == 'drain' else 2
            equal([e['continuation_before'], e['continuation'], e['ready_tail'], e['files'],
                   e['owner_epoch_before'], e['manifest_epoch_before'], e['epoch'], e['replay_after'],
                   e['next_wal']], ['Low', 'Low', 709, files, 2, prior_manifest,
                                    prior_manifest + 1, watermark, watermark + 1])
        elif name == 'ms148_d_duplicate':
            duplicate = e
            equal([e['cut'], e['sequence']], [state['cut'], state['sequence']])
        elif name == 'ms148_d_offline':
            refs = e['refs']
            proof.check_id_highwater_sample(refs)
            equal([refs['inventory']['verified_suffix_files'], refs['head']['writer_epoch']], [0, epoch])
            equal([len(refs['head']['l0']), refs['head']['compacted']], [1, []])
            require(proof.reference_keys(run, refs) <= listing.keys(), 'lost offline reference')
            selected = sorted(proof.reference_keys(run, dict(refs, protected=[])))
        elif name == 'ms148_d_denied':
            equal(e['selected'], selected)
            require(e['status'] == 403 and set(e['keys']) & set(e['selected']), 'untested denial')
        elif name == 'ms148_d_sst':
            sst, output = e, e['output']
            proof.check_id_highwater_sample(e['before'])
        elif name == 'ms148_d_frontier':
            frontier = e
            proof.check_id_highwater_sample(e['refs'])
        elif name == 'ms148_d_released':
            equal([e['offers_held'], state['sequence']], [4, 6])
            fourth = oracle_ns
        elif name == 'physical_inventory_seed':
            require(not obsolete and case in ('pressure', 'refusal'), 'unexpected injection')
            obsolete, sentinel = set(e['eligible']), e['newer']
            require(len(obsolete) == SYNTHETIC and sentinel not in obsolete
                    and obsolete | {sentinel} <= e['inventory'].keys(), 'insufficient pressure')
        elif name == 'ms148_d_preserved':
            equal({k: v for k, v in e['status'].items() if k != 'activation_work'},
                  {k: v for k, v in refused_status.items() if k != 'activation_work'})
        elif name == 'ms148_d_refusal':
            refused_status = e['status']
            op = 2 if case == 'pressure' else 1
            equal([e['before_gate'], e['op'], e['cut']], [case == 'pressure', op, state['cut']])
            equal(refused_status, status if case == 'pressure' else {'status':'absent'})
            refs = e['refs']
            equal([refs['gc']['compaction_low_watermark_ms'], len(refs['head']['l0']),
                   refs['inventory']['verified_suffix_files'], refs['recovery']],
                  [0, op + 1, op - 1, {'continuation':'Low', 'ready_tail':896}])
            require(obsolete | {sentinel} <= e['before'].keys(), 'refusal without pressure')
        elif name in ('ms148_flush', 'ms148_collection', 'ms148_settled'):
            require(case in ('pressure', 'refusal') and len(pressure_settle) < 11, 'extra settlement')
            pressure_settle.append(e)
        elif name == 'ms148_d_restored':
            equal([e['cut'], e['op'], e['removed'], e['sentinel']],
                  [state['cut'], 2 if case == 'pressure' else 1, sorted(obsolete), sentinel])
            sample = pressure_settle[-1]
            cutoff = sample['cutoff_ms']
            require(cutoff and all(proof.ulid_timestamp_ms(Path(k).stem) < cutoff for k in obsolete)
                    and obsolete.isdisjoint(sample['inventory']) and sentinel in sample['inventory'],
                    'invalid pressure retirement')
        elif name == 'ms148_d_control':
            answer = e['result']
            controls.append((e['command'], answer['status']))
            if answer['status'] == 'rejected':
                equal(answer, {'status':'rejected'})
            else:
                equal(answer['operation'], int(e['command'].split()[1]))
            if case in LIFECYCLE and answer['status'] in ('pending', 'verified'):
                start_ms = answer['started_ms']
                equal(start_ms, build_starts.setdefault(answer['operation'], start_ms))
            if case in ('build', 'tail4') and answer['status'] == 'active':
                require(e['ns'] - initial_ns < 20 * SECOND, 'activation after pending deadline')
            if answer['status'] == 'verified':
                equal(answer['copied'], size)
            if answer['status'] == 'active':
                generation = answer['operation']
            if answer['status'] == 'dropped':
                generation = None
        elif name == 'ms148_d_lifecycle':
            status = e['status']
            phase = {'build':'pending', 'tail4':'pending', 'activate':'active',
                     'drop':'dropped', 'rebuild':'active'}.get(case, 'cancelled')
            reason = 'operator' if case == 'cancel' else 'capacity' if phase == 'cancelled' else None
            equal([status['status'], status['reason'], status['retained'], status['at']['end']],
                  [phase, reason, 4 if case == 'tail4' else 0, state['cut']])
            equal([status['start'], status['at'], status['copied'], status['applied']],
                  [intent_boundary(states[1]), intent_boundary(state), 0, 0])
            recovered_intent(case, status, build_starts)
            require(0 < prior_ns - worker_ns <= e['elapsed_ns'] <= e['ns'] - initial_ns < 20 * SECOND,
                    'missed lifecycle deadline')
        elif name == 'ms148_d_pin':
            equal(e['pin'], dict(status='protected', id=1, cut=states[1]['cut'], rows=states[1]['sales']['rows']))
            equal([e['current'], state['sequence']], [state['cut'], 2])
            require(0 < e['elapsed_ns'] < 2 * SECOND, 'lost reader pin')
            require(0 < e['before_count'] < e['during_count'], 'no update while pinned')
            for stage in ('before', 'during'):
                probe.checkpoints.append((e[stage + '_count'], e[stage], e['ns']))
                pin_wals.update(k for k in e[stage] if '/wal/' in k and e[stage][k])
            pin_result = e['pin']
        elif name == 'ms148_d_release':
            equal([e['restored'], e['released'], e['retired']],
                  [pin_result, {'status':'released', 'id':1}, {'error':'RS_SNAPSHOT_EXPIRED'}])
        elif name == 'ms140_fault_hit':
            equal([e['operation'], e['slot'], e['request'], e['withheld_reply'], e['in_flight']],
                  ['renew', 0, 3, True, 1])
            renew_key = e['key']
        elif name == 'ms140_fault_resolved':
            equal([e['operation'], e['slot'], e['request'], e['action'], e['outcome'],
                   e['upstream_status'], e['key'], e['marker'], e['selected']],
                  ['renew', 0, 3, 'drop', 'not_sent', None, renew_key, True, False])
        elif name == 'ms148_d_client':
            equal([e['case'], e['carried'], e['first'], e['request']],
                  [case, {'lag3': 3, 'lag4': 4, 'sink': 1}.get(case, 0), 1, request])
            if case == 'absolute':
                require(prior_ns <= registered_ns + e['age_ns'] <= e['ns'], 'registration clock')
            else:
                check_age(registered_ns, prior_ns, e)
        elif name == 'ms148_d_expired':
            equal(e['expired'], dict(error='RS_CURSOR_EXPIRED', sqlstate='55000', last=1,
                                     earliest=state['sequence'], resnapshot=True))
            if case == 'absolute':
                absolute_lease(e['periods'])
                require(prior_ns <= registered_ns + e['age_ns'] <= e['ns']
                        and e['age_ns'] >= 120 * SECOND
                        and e['ns'] - renewals[-1] < 60 * SECOND, 'wrong expiry evidence')
                for renewal, target in zip(renewals, (35, 66)):
                    require(target * SECOND <= renewal - registered_ns < (target + 5) * SECOND,
                            'untimely absolute renewal')
            else:
                check_age(registered_ns, prior_ns, e)
                equal(e['periods'], None)
            expired_ns = e['ns']
        elif name == 'ms148_d_reregister':
            equal([e['generation'], e['request']], [client, request])
            equal(e['stale'], {'error':'invalid identity'})
            require(e['started_ns'] - registered_ns >= 5 * SECOND, 'premature reregistration')
            registered_ns = e['started_ns']
            expected_wal[registration_index] = (registered_ns, registration_ns)
            require(expired_ns <= registered_ns <= registration_ns, 'resnapshot clock')
        elif name == 'ms148_registered':
            registered += 1
            equal([e['stale_denied'], e['generation'], e['sequence']], [0, 1, 1])
            registered_ns = e['started_ns']
            require(initial_ns <= registered_ns <= registration_ns, 'registration clock')
            check_age(registered_ns, previous_current_ns, first_current)
            expected_wal[registration_index] = (registered_ns, registration_ns)
        elif name == 'ms148_current':
            require(client > 0 and case in DELIVERY, 'unexpected current check')
            equal([e['generation'], e['sequence'], e['request']], [client, state['sequence'], request])
            if not registered:
                first_current, previous_current_ns = e, prior_ns
            else:
                check_age(registered_ns, prior_ns, e)
        elif name == 'ms140_fault_applied':
            equal(e['slot'], 0)
            previous_ns = e['ns']
            source = states[e['boundary'][0]]
            equal([e['boundary'], e['rows']], [boundary(source), len(sales(source))])
            applies.append((e['boundary'][0], e['snapshot'], e['replay']))
            app.append('apply')
        elif name == 'ms140_fault_control':
            equal(e['operation'], {'registered':'register', 'acked':'ack', 'renewed':'renew',
                                   'RS_CURSOR_EXPIRED':'renew'}.get(e['outcome']))
            app.append(e['outcome'])
            if e['outcome'] == 'renewed':
                renewals.append(e['ns'])
            equal(e['slot'], 0)
            if e['outcome'] != 'RS_CURSOR_EXPIRED':
                request += 1
                count = 2 if request == 1 else 1  # Initial grant before Register.
                expected_wal.extend([(previous_ns, e['ns'])] * count)
                previous_ns = e['ns']
            if e['operation'] == 'register':
                registration_ns = e['ns']
                registration_index = len(expected_wal) - 1
                client += 1
                equal(e['generation'], client)
            equal(e['request'], request + int(e['outcome'] == 'RS_CURSOR_EXPIRED'))
        elif name == 'oracle':
            previous, state = state, e['expected']
            oracle_ns = e['ns']
            equal([state['lineage'][k] for k in ('mapping','gap','gaps')], [1, None, []])
            check = Replay([e])
            check.state, check.n, check.special = previous, size, None
            check.offers = previous['sequence'] if previous else 0
            check.oracle([101, 1, 300 if check.offers % 2 else 200] if previous else None)
            require(len(states) < 6, 'unexpected prefix source offer')
            states[state['sequence']] = state
        elif name == 'feedback':
            equal(e['slot'], 'wfslot')
            require(0 <= e['lag'] <= 32 << 20, 'source lag')
            cut = state['cut']
            equal([e['active'], e['confirmed'], e['cut'], e['positions']], [True, cut, cut, [cut] * 3])
            feedback = cut
            feedback_ns = e['ns']
            feedbacks += 1
        elif name == 'ms148_opened':
            opened.append(e['mode'])
            require(0 < e['elapsed_ns'] <= 20 * SECOND and
                    max(excluded_at, spec['ns']) <= e['started_ns'] <= worker_ns <= feedback_ns
                    <= e['started_ns'] + e['elapsed_ns'] <= e['ns'], 'missed activation deadline')
            equal([e['lineage'], e['ready'], feedback], [state['lineage'], {'ready':state['cut']}, state['cut']])
            if e['mode'] == 'resume':
                require(0 < excluded_at < e['ns'], 'unexcluded resume')
                resumes += 1
                cold.append(e['elapsed_ns'])
        elif name == 'ms148_observed':
            kind = e['kind']
            last_sample_ns = e['ns']
            if kind == 'init':
                initial_ns = e['ns']
            if kind == 'data':
                read_ns = e['ns']
            kinds.append(kind)
            value = e['value']
            equal(value['data_admission'], 'available')
            data = results(state, value, e['q4'], generation, size)
            ledger = value['ledger']
            pending = (kind == 'build' or kind == 'resume' and case in ('build', 'tail4')
                       or kind == 'data' and case in ('inline', 'tail4'))
            equal(ledger['budget']['terminal_wal'] is not None, pending)
            if kind in ('init', 'resume'):
                epoch = sum(isinstance(x, tuple) for x in starts) - len(denials)
                equal(ledger['epoch'], epoch)
                last_manifest = startup[1] if startup else 0
                startup = ledger['startup_remaining'], ledger['startup_manifest']
                compacted = ledger['startup_compacted']
                if kind == 'resume':
                    cold_runs(case, output, compacted)
                    manifest = max(int(Path(k).stem) for k in listing if '/manifest/' in k)
                    equal(startup[1], manifest)
                    require(manifest > last_manifest and len(set(compacted)) == len(compacted)
                            and set(compacted) <= {Path(k).stem for k in listing if '/compacted/' in k},
                            'wrong cold selection')
                    remaining = startup[0] - (size + 1 if case == 'pressure' and resumes == 1 else 0)
                else:
                    equal(startup, [8192, 0])
                    equal(compacted, [])
            equal([ledger['startup_remaining'], ledger['startup_manifest']], startup)
            equal(ledger['startup_compacted'], compacted)
            cancelled = kind == 'resume' and case == 'pressure' and resumes == 1
            if cancelled or kind == 'refusal':
                physical_denial(value)
            if kind in ('init', 'resume', 'data', 'inline'):
                expected_wal.extend([(previous_ns, feedback_ns)] * (1 + int(cancelled)))
            elif kind in ('protect', 'release', 'build', 'activate', 'drop'):
                expected_wal.append((previous_ns, e['ns']))
            previous_ns = e['ns']
            if kind == 'settled':
                sample = Replay(pressure_settle + [e])
                sample.state, sample.run, sample.n = state, run, size
                sample.remaining, sample.epoch, sample.startup = remaining, epoch, startup
                sample.bag = raw_results(state)
                sample.workers, sample.resources, sample.startup_compacted = workers, probe.resources, compacted
                sample.settle('restoration')
                equal(sample.row, None)
                probe.verified_rows.extend(sample.verified_rows)
                probe.checkpoints.extend(sample.checkpoints)
            else:
                probe.epoch = epoch
                probe.resource_sample(value, kind)
            debit = {'init': 0, 'resume': 0, 'refusal': 0, 'settled': 0, 'duplicate': 0, 'build':size + 1, 'activate':size + 1,
                     'data':4, 'inline':size + 4, 'register':3, 'resnapshot':2, 'ack':1, 'drop':1,
                     'protect':1, 'release':1, 'renew':1}[kind]
            if kind == 'duplicate':
                equal([data['wal_rows'], data['batch_rows']], [0, 0])
            if kind in ('data', 'inline'):
                equal([data['wal_rows'], data['batch_rows'], feedback], [debit, debit + 2, state['cut']])
            remaining -= debit
            equal([ledger['epoch'], ledger['remaining']], [epoch, remaining])
            maximum = 8192 - size - len(state['orders']['rows']) - len(state['sales']['rows']) - 2
            require(0 <= remaining <= maximum, 'overdraft')
        elif name == 'ms148_offer':
            require(case in PHYSICAL and offers == 1 and prior_ns <= e['started_ns'] <= e['ns'],
                    'unexpected physical offer')
            equal([e['key'], e['fields'], e['sequence']], [101, 'customer_id=1, amount=3', 2])
            offer = e
        elif name == 'ms148_verified':
            verified_ns = e['ns']
            timed_update(offer, oracle_ns, feedback_ns, read_ns, e)
            equal([e['cut'], e['sequence'], e['debit'], e['remaining']], [state['cut'], 2, 4, remaining])
        elif name == 'ms148_d_ready':
            ready = e
            break
    equal(ordered, order)
    equal(headers, ['fixture_start', 'ms140_clock', 'ms140_store_open', 'ms140_commit_clock',
                    'fixture_pin', 'ms148_start', 'ms148_d_start'])
    equal(starts, schedule(case))
    equal(sampled, workers - 1)
    require(slot is not None, 'missing slot')
    equal([slot['slot'], slot['confirmed']], ['wfslot', states[1]['cut']])
    require(len(slot['positions']) == 3 and all(
        v is None or 0 <= v <= states[1]['cut'] for v in slot['positions']), 'initial feedback')
    require(state['source'].endswith(f":wfslot:{states[1]['cut']}"), 'wrong source slot')
    verify_barriers(case, observed, exits)
    require(ready is not None, 'missing cold continuation')
    equal(controls, commands(case, states[1]['cut'], state['cut']))
    equal(kinds, prefix(case))
    equal(opened, [k for k in kinds if k in ('init', 'resume')])
    equal(feedbacks, len(opened) + kinds.count('data') + kinds.count('inline'))
    equal(state['sequence'], 1 + kinds.count('data') + kinds.count('inline') + int(case in ('after', 'held')))
    equal(denials, {'held':['owner busy', 'exclusion required'], 'dependency':['native: ']}.get(case, []))
    expected_applies = [(1, True, False)] if case in DELIVERY else []
    expected_applies += {'lag3': [(i, False, False) for i in (2, 3, 4)],
                         'lag4': [(5, True, False)], 'absolute': [(1, True, False)],
                         'sink': [(2, False, False), (2, False, True)]}.get(case, [])
    equal(applies, expected_applies)
    equal(registered, int(case in DELIVERY))
    snapshot = ['registered', 'apply', 'acked']
    expected_app = list(snapshot) if case in DELIVERY else []
    expected_app += {'lag3': ['apply', 'acked'] * 3, 'lag4': ['RS_CURSOR_EXPIRED'] + snapshot,
                     'sink': ['apply', 'apply', 'acked'], 'renew-drop': ['renewed'],
                     'absolute': ['renewed', 'renewed', 'RS_CURSOR_EXPIRED'] + snapshot}.get(case, [])
    equal(app, expected_app)
    equal(resumes, 2 if case in ('pressure', 'refusal') else 1)
    equal(drained, int(case in ('held', 'after', 'owner', 'drain', 'refusal', 'pressure')))
    require(generation and (client > 0) == (arm == 'delivery'), 'missing restored generation')
    equal([ready['case'], ready['epoch'], ready['cut'], ready['sequence'], ready['offers'], ready['debits']],
          [case, epoch, state['cut'], state['sequence'], offers, debits])

    selected = (e for e in events if e['event'].startswith(('ms148_', 'ms140_fault_'))
                or e['event'] in expected
                or e['event'] in ('drain_inventory', 'drain_result', 'physical_inventory_seed', 'oracle',
                                  'feedback', 'ms140_store_close', 'ms140_exit', 'child_high_water',
                                  'dropped', 'cleanup_verified', 'start', 'silo_teardown', 'silo_stop',
                                  'silo_network_teardown', 'fixture_pin', 'fixture_start', 'slot_initial',
                                  'ms140_clock', 'ms140_store_open', 'ms140_commit_clock'))
    t = Replay(selected)
    t.n, t.arm, t.state, t.generation = size, arm, state, generation
    t.bag, t.special, t.startup = raw_results(state), None, startup
    t.offers, t.debits, t.client, t.request = offers, debits, client, request
    t.remaining, t.epoch, t.after = remaining, epoch, ready['ns']
    t.run = run
    t.last_ns, t.registered_ns = ready['ns'], registered_ns
    t.workers, t.resources, t.startup_compacted = workers, probe.resources, compacted
    for i in range(1, 34):
        if t.at('ms148_current'):
            t.current()
            t.register()
        t.offers += 1
        prior_ns = t.last_ns
        if i != 4:
            offer = t.take('ms148_offer')
            require(prior_ns <= offer['started_ns'] <= offer['ns'], 'offer clock')
            key = 102 if i == 2 else 101 if i < 4 else 104
            assignment = ('customer_id=2' if i <= 2 else 'customer_id=1' if i == 3
                          else 'amount=2' if i % 2 else 'amount=3')
            equal([offer['sequence'], offer['key'], offer['fields']], [state['sequence'] + i, key, assignment])
        previous, t.state = t.state, t.take('oracle')['expected']
        oracle_ns = t.last_ns
        debit, batch = step(previous, t.state, i)
        t.bag = raw_results(t.state)
        t.feedback()
        feedback_ns = t.last_ns
        data = t.observe('replace' if i == 4 else 'data', debit)
        read_ns = t.last_ns
        equal(t.admission, 'available')
        equal([data['wal_rows'], data['batch_rows']], [debit, batch])
        if client:
            t.delivery(False)
        t.debits += debit
        verified_lower = t.last_ns
        verified = t.take('ms148_d_replace' if i == 4 else 'ms148_verified')
        equal(verified['cut'], t.state['cut'])
        if i == 4:
            commit_clock(verified)
            require(prior_ns <= verified['started_ns'] <= oracle_ns <= verified_lower
                    <= verified['started_ns'] + verified['elapsed_ns'] <= verified['ns'], 'replace clock')
        else:
            timed_update(offer, oracle_ns, feedback_ns, read_ns, verified)
            equal([verified['debit'], verified['sequence'], verified['remaining']],
                  [debit, t.state['sequence'], t.remaining])
        done = t.take('ms148_d_followup')
        equal([done[k] for k in ('index', 'sequence', 'cut', 'generation', 'delivery')],
              [i, state['sequence'] + i, t.state['cut'], generation, bool(client)])
        if i == 1:
            first_ns = done['ns'] - excluded_at
            since_exit = done['ns'] - death if death else None
    settled = t.settle('interruption')
    equal(t.admission, 'available')
    last_sample_ns = t.last_ns
    if output:
        disposal = t.take('ms148_d_disposal')
        equal(disposal['key'], output)
        require(disposal['absent'] or output in proof.reference_keys(t.run, settled), 'orphan output')
    t.current()
    high_water(t.take('child_high_water'))
    equal(sampled, workers)
    close(t.take('ms140_store_close'), t)
    final = t.take('ms148_d_quiescent')
    if output and disposal['absent']:
        require(output not in final['inventory'], 'retired output reappeared')
    quiescent(final, t.state['cut'], listing)
    dropped = t.take('dropped')
    equal([dropped['slot'], dropped['cut']], ['wfslot', t.state['cut']])
    end = t.take('ms148_d_end')
    equal([end['case'], end['cut'], end['sequence']], [case, t.state['cut'], t.state['sequence']])
    close(t.take('ms140_store_close'), t)
    equal(len(wal), len(expected_wal))
    for mutation, (start, finish) in zip(wal, expected_wal):
        require(start <= mutation['started_ns'] <= mutation['ended_ns'] <= finish, 'mistimed prefix WAL')
    require(obsolete <= deleted, 'missing confirmed orphan deletion')
    if case == 'lag3':
        require(pin_wals and pin_wals <= deleted, 'missing pin WAL retirement')
    teardown, stop, network = t.take('silo_teardown'), t.take('silo_stop'), t.take('silo_network_teardown')
    silo = pin['silo']
    equal([teardown['container_id'], teardown['removed'], stop['container_id'], stop['returncode'],
           network['network_id'], network['removed']],
          [silo['container_id'], True, silo['container_id'], 0, silo['network_id'], True])
    equal(t.take('cleanup_verified')['fixture_id'], fixture['fixture_id'])
    complete = t.take('ms148_complete')
    equal([complete['outcome'], complete['stats'], complete['mutation_bytes'], complete['mutations']],
          ['interrupt', stats, price, mutations])
    equal(ambiguous, int(case in ('held', 'flush', 'output', 'renew-drop')))
    budget = stats['request_budget']
    require(t.row is None and not t.wal and 2 <= workers <= 20
            and end['ns'] - scenario_ns < pin['max_seconds'] * SECOND
            and complete['ns'] - fixture['ns'] <= 480 * SECOND and not budget['refused']
            and budget['total'] == budget['product'] + budget['control']
            and budget['product'] <= pin['max_requests'] - 120 and budget['control'] - budget['cleanup'] <= 88
            and budget['cleanup'] <= 32 and price <= 4 << 20 and mutations <= 8192
            and not any(stats[k] for k in ('failed_deletes', 'containment_stops',
                                            'transport_failure_total', 'operations_inflight'))
            and stats['peak_count'] < 768 and stats['peak_bytes'] < 48 << 20, 'fixture accounting')
    return dict(case=case, size=size, revision=pin['source_revision'], tree=pin['source_tree_sha256'],
                binary=pin['binary_sha256'], first_after_exclusion_ns=first_ns, followups=33,
                first_after_exit_ns=since_exit, reopen_ns=cold, inspection_ns=inspections,
                peak_rss=probe.rss, child_cpu_seconds=probe.cpu, resources=t.resources,
                selected=probe.verified_rows + t.verified_rows,
                pin_wals_retired=sorted(pin_wals & deleted),
                registrations=t.client, requests=budget, mutations=mutations, mutation_bytes=price,
                settled=t.settled, synthetic_pressure=case in ('pressure', 'refusal'),
                elapsed_ns=complete['ns'] - fixture['ns'])


if __name__ == '__main__':
    from native_ms148_reduce import records
    parser = argparse.ArgumentParser(description='Replay a single registered short history')
    parser.add_argument('trace', type=Path)
    parser.add_argument('sha256')
    parser.add_argument('revision')
    parser.add_argument('tree_sha256')
    parser.add_argument('binary_sha256')
    parser.add_argument('size', type=int, choices=(32, 1024))
    parser.add_argument('case', choices=CASES)
    parser.add_argument('--expected-daemon', default=DEFAULT_DAEMON)
    args = parser.parse_args()
    args.arm = 'delivery' if args.case in DELIVERY else 'ordinary'
    args.control = args.prefix = None
    args.uninterrupted = False
    summary = replay(records(args.trace, args.sha256, interrupt=True), args.case, args.size, args)
    print(json.dumps(dict(summary, sha256=args.sha256), sort_keys=True))
