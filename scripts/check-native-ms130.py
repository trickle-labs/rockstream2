"""One bounded MS-130 SQL replay on the exclusive MS-120 process fixture."""
import argparse
import json
import signal
import time

import native_lifecycle_faults
import native_lifecycle_costs
from pathlib import Path

from native_lifecycle_fixture import fixture
from native_ms130_oracle import raw_bag, snapshot, verify_view
from importlib.util import module_from_spec, spec_from_file_location

spec = spec_from_file_location('lifecycle', Path(__file__).with_name('check-native-lifecycle.py'))
lifecycle = module_from_spec(spec)
spec.loader.exec_module(lifecycle)


def exercise(run, base, proof, query, history):
    equal, record = base.equal, proof.record
    a = """
      UPDATE customers SET region='South' WHERE customer_id=1;
      UPDATE orders SET amount=25 WHERE order_id=102;
      INSERT INTO orders VALUES (104,2,4);
      DELETE FROM orders WHERE order_id=103;
    """
    b = base.B + "INSERT INTO orders VALUES (103,2,7);"
    keys_a = keys_b = [('C', 1), ('O', 102), ('O', 104), ('O', 103)]

    def bag(value):
        return {tuple(row): weight for row, weight in value['rows']}

    def view(ask, state, generation, plan):
        bag = snapshot(run.sql, query)
        start = time.monotonic_ns()
        observed = ask('view')
        verify_view(observed, query=query, generation=generation, plan=plan,
                    cut=state['cut'], sequence=state['sequence'], bag=bag)
        record('ms130_view', query=query, cut=state['cut'], sequence=state['sequence'],
               latency_ns=time.monotonic_ns()-start, value=observed,
               access=ask('status').get('access'))
        return observed

    def control(ask, command, expected):
        start = time.monotonic_ns()
        result = ask(command)
        equal(result['status'], expected)
        record('ms130_control', query=query, command=command, status=expected,
               latency_ns=time.monotonic_ns()-start, result=result)

    def advance(ask, prior, sql, keys):
        start = time.monotonic_ns()
        state = run.change(prior, sql, keys)
        run.observe(ask, state)
        record('ms130_advance', query=query, cut=state['cut'], sequence=state['sequence'],
               latency_ns=time.monotonic_ns()-start, mutations=len(keys))
        return state

    with run.process('init', fault='manual', kill=True) as (ask, _):
        ready = ask()
        s = run.snapshot()
        equal(ready, {'ready': s['cut']})
        run.observe(ask, s)
        view(ask, s, None, None)
        seed_bag = snapshot(run.sql, query)
        control(ask, f"build 1 0 {s['cut']}", 'pending')
        control(ask, 'step 1', 'pending')
        first = advance(ask, s, a, keys_a)
        view(ask, first, None, None)
        control(ask, 'verify 1', 'verified')
        control(ask, f"activate 1 {first['cut']}", 'active')
        first_view = view(ask, first, 1, 'scan')
        control(ask, f"build 2 1 {first['cut']}", 'pending')
        control(ask, 'verify 2', 'verified')
        middle = advance(ask, first, b, keys_b)
        view(ask, middle, 1, 'scan')
        control(ask, f"activate 2 {first['cut']}", 'rejected')
        proof.require(snapshot(run.sql, query) == seed_bag, 'B must restore seed bag')
        latest = advance(ask, middle, a, keys_a)
        latest_view = view(ask, latest, 1, 'scan')
        proof.require(bag(first_view) == bag(latest_view), 'A and C differ')
        proof.require(first['cut'] != latest['cut'], 'distinct W5 identities')
        control(ask, f"activate 2 {first['cut']}", 'rejected')
        control(ask, f"activate 2 {latest['cut']}", 'rejected')
        control(ask, 'verify 2', 'verified')
        control(ask, f"activate 2 {latest['cut']}", 'active')
        view(ask, latest, 2, 'indexed')
        latest = advance(ask, latest, """
            INSERT INTO customers VALUES (0,'South');
            INSERT INTO orders VALUES (105,0,0);
            INSERT INTO orders VALUES (106,0,-4);
        """, [('C', 0), ('O', 105), ('O', 106)])
        current_view = view(ask, latest, 2, 'indexed')
        if query in (3, 4, 5):
            latest = advance(ask, latest, 'DELETE FROM orders WHERE order_id=101;', [('O', 101)])
            current_view = view(ask, latest, 2, 'indexed')
        hidden_key = 9 if query in (1, 2) else 1
        if history == 'present':
            hidden = advance(ask, latest, f'INSERT INTO orders VALUES (107,{hidden_key},20);', [('O', 107)])
            hidden_view = view(ask, hidden, 2, 'indexed')
            proof.require(bag(current_view) == bag(hidden_view), 'visible hidden change')
            latest = hidden
        record('ms130_equal_endpoint', query=query, history=history, cut=latest['cut'],
               sequence=latest['sequence'], rows=current_view['rows'])
    cold = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    proof.require(time.monotonic_ns()-cold <= 20_000_000_000, 'cold inspection deadline')
    run.drain()
    value = observed.pop('view')
    status = observed.pop('lifecycle')
    proof.verify_inspection(observed, latest, run.count)
    equal(status['status'], 'active')
    verify_view(value, query=query, generation=2, plan='indexed', cut=latest['cut'],
                sequence=latest['sequence'], bag=snapshot(run.sql, query))
    record('ms130_cold', query=query, latency_ns=time.monotonic_ns()-cold,
           status=status, view=value, inspection=observed)
    _, drained = proof.drain_process(run, expected_files=0, expected_continuation='Low',
                                     expected_ready_tail=896, allow_prior_expiring=True)
    equal(drained['continuation'], 'Low')
    time.sleep(1.2)
    with run.process(fault='manual') as (ask, _):
        equal(ask(), {'ready': latest['cut']})
        run.observe(ask, latest)
        if query in (1, 2):
            change, keys = "INSERT INTO customers VALUES (9,'North');", [('C', 9)]
        elif query in (3, 4, 5):
            change, keys = 'DELETE FROM orders WHERE order_id=102;', [('O', 102)]
        else:
            change = 'DELETE FROM orders WHERE order_id=101; DELETE FROM orders WHERE order_id=102;'
            keys = [('O', 101), ('O', 102)]
        next_state = advance(ask, latest, change, keys)
        images = next_state['lineage']['images']
        customers = [row['C'] for row in images if 'C' in row]
        orders = [row['O'] for row in images if 'O' in row]
        actual = raw_bag(query, customers, orders)
        other_orders = ([row for row in orders if row[0] != 107] if history == 'present'
                        else orders + [[107, 9 if query in (1, 2) else 1, 2000]])
        alternate = raw_bag(query, customers, other_orders)
        proof.require(actual != alternate, 'hidden-state continuation must distinguish histories')
        record('ms130_continuation', query=query, cut=next_state['cut'], distinguished=True)
        before = view(ask, next_state, 2, 'indexed')
        record('ms130_distinguished_endpoint', query=query, history=history, cut=next_state['cut'],
               sequence=next_state['sequence'], rows=before['rows'])
        def exercise_cut(prior, sql, keys):
            state = advance(ask, prior, sql, keys)
            view(ask, state, 2, 'indexed')
            return state

        if query in (1, 2):
            # A customer with no orders, two equal matches, then the last deletion.
            next_state = exercise_cut(next_state, "INSERT INTO customers VALUES (3,'West');", [('C', 3)])
            for oid in (109, 110):
                next_state = exercise_cut(next_state, f'INSERT INTO orders VALUES ({oid},3,4);', [('O', oid)])
            for oid in (109, 110):
                next_state = exercise_cut(next_state, f'DELETE FROM orders WHERE order_id={oid};', [('O', oid)])
            next_state = exercise_cut(next_state,
                "DELETE FROM customers WHERE customer_id=3; UPDATE orders SET customer_id=1 WHERE order_id=104;",
                [('C', 3), ('O', 104)])
        if query in (6, 7):
            ids = [104, 106] + ([107] if history == 'present' else [])
            next_state = exercise_cut(next_state, ''.join(f'DELETE FROM orders WHERE order_id={i};' for i in ids),
                                      [('O', i) for i in ids])
            next_state = exercise_cut(next_state, 'DELETE FROM orders WHERE order_id=105;', [('O', 105)])
        failure = run.change(next_state, 'INSERT INTO orders VALUES (108,1,110);', [('O', 108)], freeze=True)
        run.observe(ask, failure)
        view(ask, failure, 2, 'indexed')
        after_failure = advance(ask, failure, "UPDATE customers SET region='West' WHERE customer_id=2;", [('C', 2)])
        before = view(ask, after_failure, 2, 'indexed')
        cut = after_failure['cut']
        ask('maintain')
        time.sleep(2.3)
        record('ms130_settled', query=query, objects=ask('collect')['objects'])
        control(ask, f'build 3 2 {cut}', 'pending')
        control(ask, 'step 3', 'pending')
        control(ask, 'cancel 3', 'cancelled')
        control(ask, f'activate 3 {cut}', 'rejected')
        equal(ask('view'), before)
        equal(ask('begin'), {'ok': True})
        control(ask, f'drop 4 2 {cut}', 'dropped')
        equal(ask('view'), before)
        equal(ask('end'), {'ok': True})
        view(ask, after_failure, None, None)
        native_lifecycle_costs.settle(run, ask, proof, 1, run.bucket.inventory())
        view(ask, after_failure, None, None)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--binary-sha256', required=True)
    parser.add_argument('--source-revision', required=True)
    parser.add_argument('--source-tree-sha256', required=True)
    parser.add_argument('--query', type=int, choices=range(1, 8), required=True)
    parser.add_argument('--history', choices=('present', 'absent'), default='present')
    parser.add_argument('--site', choices=('w5', 'after', native_lifecycle_faults.REPLACE, *sorted(native_lifecycle_faults.SITES)), default='w5')
    args = parser.parse_args()
    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, lifecycle.interrupted)
    with fixture(args.source_revision, args.source_tree_sha256, args.binary,
                 args.binary_sha256, 5, f'ms130-{args.query}') as resources:
        signal.signal(signal.SIGALRM, resources[1].timeout)
        resources[2].record('scenario_start', site=args.site, query=args.query, history=args.history)
        if args.site == 'w5':
            exercise(*resources, args.query, args.history)
        else:
            native_lifecycle_faults.exercise(*resources, args.site, ms130_query=args.query)
