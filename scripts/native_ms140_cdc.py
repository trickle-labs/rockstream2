"""Bounded MS-140 CDC exercises on the supervised fixture."""
import importlib.util
import json
import time
from pathlib import Path
from native_lifecycle_fixture import replacement
from native_ms130_oracle import SQL, snapshot, verify_view
from native_ms140_oracle import boundary, sales

_spec = importlib.util.spec_from_file_location('ms140_sales', Path(__file__).with_name('check-native-ms140.py'))
_driver = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_driver)
CASES = ('additive', 'frozen', 'renamed', 'identity', 'generated', 'note-over')
LIMIT_CASES = ('handoff', 'accepted-32', 'mutations', 'bytes', 'socket-auth')
MAX_TRANSACTION_CHANGES = 32
MAX_TRANSACTION_BYTES = 16 << 10


def update_32_transaction():
    statements = [
        f"UPDATE orders SET amount={40 + index} WHERE order_id={102 + index % 2};"
        for index in range(MAX_TRANSACTION_CHANGES)
    ]
    return ''.join(statements), [('O', 102), ('O', 103)]


def pgoutput_metrics(summary):
    if (type(summary) is not dict or set(summary) != {'codes', 'lengths'}
            or type(summary['codes']) is not list or type(summary['lengths']) is not list
            or len(summary['codes']) != len(summary['lengths']) or not summary['codes']
            or any(type(code) is not str or len(code) != 1 for code in summary['codes'])
            or any(type(length) is not int or length <= 0 for length in summary['lengths'])
            or summary['codes'][0] != 'B' or summary['codes'][-1] != 'C'):
        raise AssertionError('invalid pgoutput summary')
    return {
        'changes': sum(code in ('I', 'U', 'D') for code in summary['codes']),
        'bytes': sum(summary['lengths']),
        'max_frame_bytes': max(summary['lengths']),
    }


def validate_stream_case(case, summary):
    metrics = pgoutput_metrics(summary)
    if case == 'accepted-32':
        if metrics['changes'] != MAX_TRANSACTION_CHANGES:
            raise AssertionError('32-change pgoutput control')
        if metrics['bytes'] > MAX_TRANSACTION_BYTES or metrics['max_frame_bytes'] > MAX_TRANSACTION_BYTES:
            raise AssertionError('32-change transaction exceeds byte limit')
    elif case == 'mutations':
        if metrics['changes'] != MAX_TRANSACTION_CHANGES + 1:
            raise AssertionError('mutation control is not one over')
        if metrics['bytes'] > MAX_TRANSACTION_BYTES or metrics['max_frame_bytes'] > MAX_TRANSACTION_BYTES:
            raise AssertionError('mutation control also exceeds byte limit')
    elif case == 'bytes':
        if metrics['changes'] != 1 or metrics['max_frame_bytes'] <= MAX_TRANSACTION_BYTES:
            raise AssertionError('byte control does not exceed one frame')
    else:
        raise ValueError('not a stream-limit case')
    return metrics


def pgoutput_summary(run):
    if getattr(run, 'slot', 'wfslot') != 'wfslot':
        raise AssertionError('unexpected CDC fixture slot')
    raw = run.sql("""
        SELECT json_build_object(
            'codes', coalesce(json_agg(chr(get_byte(data,0)) ORDER BY ordinality), '[]'::json),
            'lengths', coalesce(json_agg(octet_length(data) ORDER BY ordinality), '[]'::json))
        FROM pg_logical_slot_peek_binary_changes('wfslot',NULL,NULL,
            'proto_version','1','publication_names','wfpub') WITH ORDINALITY
    """)
    try:
        return json.loads(raw)
    except (TypeError, ValueError) as error:
        raise AssertionError('invalid pgoutput summary') from error


def inspect_sales(run, base, proof, state, expected_bag, pin_cut=None):
    if run.workers == 2:
        _, low = proof.drain_process(run, expected_files=0, expected_continuation='Low',
                                     expected_ready_tail=896, allow_prior_expiring=True)
        base.equal([low['continuation'], low['ready_tail']], ['Low', 709])
        time.sleep(1.2)
    cold = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        base.equal(child.wait(timeout=20), 0)
        base.equal(child.stdout.read(1), '')
    elapsed = time.monotonic_ns() - cold
    proof.require(elapsed <= 20_000_000_000, 'cold inspection deadline')
    run.drain()
    value, lifecycle = observed.pop('view'), observed.pop('lifecycle')
    proof.verify_inspection(observed, state, run.count)
    base.equal(lifecycle['status'], 'active')
    if pin_cut is not None:
        base.equal(lifecycle['protection'], dict(pin_cut=pin_cut, cuts=[state['cut']],
                                                acknowledged=[state['cut'], None, None]))
    verify_view(value, query=1, generation=1, plan='scan', cut=state['cut'],
                sequence=state['sequence'], bag=expected_bag)
    proof.record('ms140_limits_inspection', cut=state['cut'], sequence=state['sequence'],
                 elapsed_ns=elapsed, view=value, protection=lifecycle.get("protection"))


def active_subscriber_parent(run, base, proof):
    sub = _driver.Subscription(0, run.ms140_credentials[0], proof.record)
    with run.process('init', fault='manual', kill=True) as (ask, _):
        ready = ask()
        state = run.snapshot()
        bag = snapshot(run.sql, 1)
        base.equal(ready, {'ready': state['cut']})
        run.observe(ask, state)
        for command, status in ((f"build 1 0 {state['cut']}", 'pending'),
                                ('verify 1', 'verified'),
                                (f"activate 1 {state['cut']}", 'active')):
            base.equal(ask(command)['status'], status)
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=state['cut'],
                    sequence=state['sequence'], bag=bag)
        base.equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
        sub.register(ask)
        sub.unit(ask, state, snapshot=True)
        sub.ack(ask)
        base.equal(ask('protect 1'), dict(status='protected', id=1, cut=state['cut'],
                                         rows=[list(row) for row in sorted(sales(state))]))
    if sub.client.boundary != boundary(state) or sub.client.pending is not None:
        raise AssertionError('subscriber did not acknowledge the parent')
    return state, bag, sub


def exported_snapshot_handoff(run, base, proof):
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'sales', SQL[0], False
    sub = _driver.Subscription(0, run.ms140_credentials[0], proof.record)
    change_a = 'UPDATE orders SET amount=25 WHERE order_id=102;'
    change_b = 'UPDATE orders SET amount=26 WHERE order_id=102;'
    keys = [('O', 102)]
    with run.process('init', fault='snapshot') as (ask, child):
        gate = base.line(child.stderr)
        if gate != 'HIT snapshot':
            raise AssertionError(f'unexpected snapshot gate: {gate!r}')
        seed = run.snapshot()
        seed_bag = snapshot(run.sql, 1)
        first = run.change(seed, change_a, keys)
        first_bag = snapshot(run.sql, 1)
        proof.require(first_bag != seed_bag, 'A did not change the SQL LEFT query')
        base.equal(run.slot_status()['confirmed'], seed['cut'])
        base.equal(ask('continue'), {'ready': seed['cut']})

        # Consume A and send feedback before making the view and subscription at A.
        run.observe(ask, first)
        base.equal(run.slot_status()['confirmed'], first['cut'])
        for command, status in ((f"build 1 0 {first['cut']}", 'pending'),
                                ('verify 1', 'verified'),
                                (f"activate 1 {first['cut']}", 'active')):
            base.equal(ask(command)['status'], status)
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=first['cut'],
                    sequence=first['sequence'], bag=first_bag)
        base.equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
        sub.register(ask)
        sub.unit(ask, first, snapshot=True)
        sub.ack(ask)

        second = run.change(first, change_b, keys)
        second_bag = snapshot(run.sql, 1)
        proof.require(second_bag != first_bag, 'B did not change the SQL LEFT query')
        run.observe(ask, second)
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=second['cut'],
                    sequence=second['sequence'], bag=second_bag)
        sub.unit(ask, second)
        sub.ack(ask)
    if sub.client.boundary != boundary(second) or sub.client.pending is not None:
        raise AssertionError('snapshot handoff did not deliver complete A and B')
    inspect_sales(run, base, proof, second, second_bag)
    proof.record('ms140_limits_handoff', outcome='passed', gate='HIT snapshot', seed=boundary(seed),
                 a=boundary(first), b=boundary(second), ready_cut=seed['cut'],
                 confirmed=run.slot_status()['confirmed'],
                 seed_rows=len(seed_bag), a_rows=len(first_bag), b_rows=len(second_bag))


def rejected_stream_limit(run, base, proof, case):
    parent, parent_bag, _ = active_subscriber_parent(run, base, proof)
    dml, reason = replacement.STREAM[case]
    with run.process('resume', error=reason) as (ask, _):
        base.equal(ask(), {'ready': parent['cut']})
        run.observe(ask, parent)
        attempted = base.commit(run.sql, dml)
        proof.require(attempted > parent['cut'], 'missing over-limit CDC transaction')
    metrics = validate_stream_case(case, pgoutput_summary(run))
    status = run.slot_status()
    base.equal(status['confirmed'], parent['cut'])
    base.equal(status['active'], False)
    proof.record('ms140_limits_rejected', case=case, parent=boundary(parent), attempted=attempted,
                 confirmed=status['confirmed'], changes=metrics['changes'],
                 bytes=metrics['bytes'], max_frame_bytes=metrics['max_frame_bytes'], guard=reason)
    inspect_sales(run, base, proof, parent, parent_bag, parent["cut"])


def repeated_update_receipt(parent):
    images = {(tag, values[0]): row for row in parent['lineage']['images']
              for tag, values in row.items()}
    changes = []
    for index in range(MAX_TRANSACTION_CHANGES):
        key = ('O', 102 + index % 2)
        old = images[key]
        new = {'O': [key[1], old['O'][1], (40 + index) * 100]}
        changes.append({'old': old, 'new': new})
        images[key] = new
    return changes, images


def accepted_32_changes(run, base, proof):
    parent, _, sub = active_subscriber_parent(run, base, proof)
    dml, _keys = update_32_transaction()
    next_state = run.change(parent, dml, _keys)
    expected_changes, final_images = repeated_update_receipt(parent)
    # Run.change records the net image diff. Replace just its receipt with
    # the independently enumerated statement sequence for this transaction.
    next_state['lineage']['receipt'][2] = expected_changes
    proof.record('ms140_ordered_receipt', receipt=next_state['lineage']['receipt'])
    if {(tag, values[0]): row for row in next_state['lineage']['images']
            for tag, values in row.items()} != final_images:
        raise AssertionError('32-change receipt image oracle differs from final PostgreSQL state')
    next_bag = snapshot(run.sql, 1)
    metrics = validate_stream_case('accepted-32', pgoutput_summary(run))
    base.equal(run.slot_status()['confirmed'], parent['cut'])
    with run.process(fault='manual') as (ask, _):
        base.equal(ask(), {'ready': parent['cut']})
        run.observe(ask, next_state)
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=next_state['cut'],
                    sequence=next_state['sequence'], bag=next_bag)
        sub.unit(ask, next_state)
        sub.ack(ask)
        ask('maintain')
        base.equal(ask('references')['inventory']['verified_suffix_files'], 0)
    if sub.client.boundary != boundary(next_state) or sub.client.pending is not None:
        raise AssertionError('32-change delivery did not commit as one envelope')
    proof.record('ms140_limits_accepted', parent=boundary(parent), committed=boundary(next_state),
                 changes=metrics['changes'], receipt_changes=len(expected_changes),
                 bytes=metrics['bytes'], max_frame_bytes=metrics['max_frame_bytes'],
                 view_rows=len(next_bag), view_multiplicity=sum(next_bag.values()))
    inspect_sales(run, base, proof, next_state, next_bag, parent['cut'])



def local_socket_auth(run, base):
    # Preserve replacement.authentication's inspect and emergency-drain path;
    # MS-140 inspection also reports the absent online view and lifecycle.
    original = replacement.verify_inspection

    def verify_ms140(value, expected, count):
        actual = dict(value)
        view, lifecycle = actual.pop('view'), actual.pop('lifecycle')
        verify_view(view, query=1, generation=None, plan='scan', cut=expected['cut'],
                    sequence=expected['sequence'], bag={})
        base.equal(lifecycle, {'status': 'absent'})
        return original(actual, expected, count)

    replacement.verify_inspection = verify_ms140
    try:
        replacement.authentication(run)
    finally:
        replacement.verify_inspection = original

def exercise_limits(run, base, proof, case):
    if case not in LIMIT_CASES:
        raise ValueError('unknown limit case')
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'sales', SQL[0], False
    if case == 'socket-auth':
        # Reuses the predecessor's private-cluster trust/SCRAM control; it never reads a passfile.
        local_socket_auth(run, base)
        proof.record('ms140_local_socket_auth', trust='accepted', unsupported='scram-sha-256')
    elif case == 'handoff':
        exported_snapshot_handoff(run, base, proof)
    elif case == 'accepted-32':
        accepted_32_changes(run, base, proof)
    else:
        rejected_stream_limit(run, base, proof, case)

def rejected_input(run, base, proof, case):
    # Keep the same sealed installation. Denied source progress must not
    # replace the last certified cut or return a subscription over a gap.
    equal = base.equal
    reason = 'delivery note limit' if case == 'note-over' else None
    with run.process('init', fault='manual', error=reason) as (ask, _):
        ready = ask()
        state = run.snapshot()
        equal(ready, {'ready': state['cut']})
        run.observe(ask, state)
        sub = _driver.Subscription(0, run.ms140_credentials[0], proof.record)
        equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
        sub.register(ask)
        sub.unit(ask, state, snapshot=True)
        sub.ack(ask)
        if reason:
            attempted = base.commit(run.sql, proof.NOTE +
                "UPDATE orders SET amount=5,note=repeat('n',33) WHERE order_id=102;")
            proof.require(attempted > state['cut'], 'missing oversized transaction')
    guard = reason or ('source continuity' if case == 'publication' else 'publication coverage')
    if not reason:
        if case == 'publication':
            query = "SELECT oid FROM pg_publication WHERE pubname='wfpub'"
            old = run.sql(query)
            run.sql('DROP PUBLICATION wfpub; CREATE PUBLICATION wfpub FOR TABLE customers,orders;')
            new = run.sql(query)
            proof.require(old.isdigit() and new.isdigit() and old != new, 'publication identity unchanged')
            proof.record('ms140_publication_changed', old=int(old), new=int(new), cut=state['cut'])
        else:
            run.sql(proof.DDL[case])
        if case == 'identity':
            # Observe real pgoutput. After U and the relation OID there must be
            # N (new tuple only), so the engine cannot reconstruct a FULL preimage.
            attempted = base.commit(run.sql, 'UPDATE orders SET amount=11 WHERE order_id=101;')
            proof.require(attempted > state['cut'], 'missing post-DDL transaction')
            marker = run.sql("""SELECT chr(get_byte(data,5))
              FROM pg_logical_slot_peek_binary_changes('wfslot',NULL,NULL,
                 'proto_version','1','publication_names','wfpub')
              WHERE get_byte(data,0)=ascii('U')""")
            equal(marker, 'N')
            proof.record('ms140_before_image_absent', new_tuple_first=True, attempted=attempted)
        elif case == 'renamed':
            equal(run.sql("SELECT count(*) FROM pg_attribute WHERE attrelid='orders'::regclass AND attname='cost' AND NOT attisdropped"), '1')
        run.reject(guard)
        run.drain()
        # The rejected resume opened the second writer before source checks.
        proof.drain_process(run, expected_files=0, expected_continuation='Low',
                            expected_ready_tail=896, allow_prior_expiring=True)
        time.sleep(1.2)
    equal(run.slot_status()['confirmed'], state['cut'])
    started = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    proof.require(time.monotonic_ns() - started <= 20_000_000_000, 'cold inspection deadline')
    run.drain()
    equal(observed.pop('view'), {'error': 'absent'})
    equal(observed.pop('lifecycle')['status'], 'absent')
    proof.verify_inspection(observed, state, run.count)
    proof.record('ms140_rejection', case=case, cut=state['cut'], guard=guard)


def exercise(run, base, proof, case):
    if case not in CASES:
        raise ValueError('unknown CDC case')
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'sales', SQL[0], False
    if case not in ('additive','frozen'):
        return rejected_input(run, base, proof, case)
    equal = base.equal
    sub = _driver.Subscription(0, run.ms140_credentials[0], proof.record)

    def view(ask, state):
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=state['cut'],
                    sequence=state['sequence'], bag=snapshot(run.sql, 1))

    def advance(ask, state, dml):
        if case == 'frozen':
            first = state['sequence'] == 1
            state = run.change(state, f"UPDATE orders SET amount={110 if first else 21} WHERE order_id=102;",
                               [('O', 102)], freeze=first)
            for name in ('orders', 'r3'):
                equal(state[name]['status'], 'quarantined')
                equal(state[name]['error_code'], '22003')
        else:
            state = run.change(state, dml, [('O', 102)], mapping=2)
            equal(state['lineage']['mapping'], 2)
        run.observe(ask, state)
        sales(state)
        view(ask, state)
        sub.unit(ask, state)
        sub.ack(ask)
        return state

    with run.process('init', fault='manual', kill=True) as (ask, _):
        ready = ask()
        state = run.snapshot()
        equal(ready, {'ready': state['cut']})
        run.observe(ask, state)
        for cmd, status in ((f"build 1 0 {state['cut']}", 'pending'), ('verify 1', 'verified'),
                            (f"activate 1 {state['cut']}", 'active')):
            equal(ask(cmd)['status'], status)
        view(ask, state)
        equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
        sub.register(ask)
        sub.unit(ask, state, snapshot=True)
        sub.ack(ask)
        pin = ask('protect 1')
        rows = [[*row] for row, weight in sorted(sales(state).items()) for _ in range(weight)]
        equal(pin, {'status': 'protected', 'id': 1, 'cut': state['cut'], 'rows': rows})
        mapped = advance(ask, state, 'ALTER TABLE orders ADD COLUMN note text COLLATE "C";'
                         "UPDATE orders SET amount=3,note=repeat('x',32) WHERE order_id=102;")
        equal(ask('protect 1'), pin)
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    run.drain()
    value, lifecycle = observed.pop('view'), observed.pop('lifecycle')
    proof.verify_inspection(observed, mapped, run.count)
    equal(lifecycle['status'], 'active')
    verify_view(value, query=1, generation=1, plan='scan', cut=mapped['cut'],
                sequence=mapped['sequence'], bag=snapshot(run.sql, 1))
    proof.drain_process(run, expected_files=0, expected_continuation='Low', expected_ready_tail=896,
                        allow_prior_expiring=True)
    with run.process(fault='manual') as (ask, _):
        equal(ask(), {'ready': mapped['cut']})
        run.observe(ask, mapped)
        view(ask, mapped)
        equal(ask('protect 1'), pin)
        advance(ask, mapped, 'UPDATE orders SET amount=4,note=NULL WHERE order_id=102;')
        equal(ask('protect 1'), pin)
        equal(ask('release 1'), {'status': 'released', 'id': 1})
        equal(sub.mutate(ask, 'cancel'), {'status': 'cancelled'})
