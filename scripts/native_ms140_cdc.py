"""Bounded MS-140 CDC exercises on the supervised fixture."""
import importlib.util
import json
from pathlib import Path
from native_ms130_oracle import SQL, snapshot, verify_view
from native_ms140_oracle import sales

_spec = importlib.util.spec_from_file_location('ms140_sales', Path(__file__).with_name('check-native-ms140.py'))
_driver = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_driver)
CASES = ('additive',)


def exercise(run, base, proof, case):
    if case not in CASES:
        raise ValueError('unknown CDC case')
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'sales', SQL[0], False
    equal = base.equal
    sub = _driver.Subscription(0, run.ms140_credentials[0], proof.record)

    def view(ask, state):
        verify_view(ask('view'), query=1, generation=1, plan='scan', cut=state['cut'],
                    sequence=state['sequence'], bag=snapshot(run.sql, 1))

    def advance(ask, state, dml):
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
