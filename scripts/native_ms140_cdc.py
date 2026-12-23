"""Bounded MS-140 CDC exercises on the supervised fixture."""
import importlib.util
import json
import time
from pathlib import Path
from native_ms130_oracle import SQL, snapshot, verify_view
from native_ms140_oracle import sales

_spec = importlib.util.spec_from_file_location('ms140_sales', Path(__file__).with_name('check-native-ms140.py'))
_driver = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_driver)
CASES = ('additive', 'frozen', 'renamed', 'identity', 'generated', 'note-over')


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
    if not reason:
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
        run.reject('publication coverage')
        run.drain()
        # The rejected resume opened the second writer before source checks.
        proof.drain_process(run, expected_files=0, expected_continuation='Low',
                            expected_ready_tail=896, allow_prior_expiring=True)
        time.sleep(1.2)
    equal(run.slot_status()['confirmed'], state['cut'])
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    run.drain()
    equal(observed.pop('view'), {'error': 'absent'})
    equal(observed.pop('lifecycle')['status'], 'absent')
    proof.verify_inspection(observed, state, run.count)
    proof.record('ms140_rejection', case=case, cut=state['cut'], guard=reason or 'publication coverage')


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
