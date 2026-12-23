"""Offline-reviewed MS-140 SQL matrix exercise for the supervised fixture."""
import json
import time
from contextlib import closing
from tempfile import TemporaryDirectory

from native_ms140_combined import ViewSubscription
from native_ms140_oracle import boundary
from collections import Counter
from pathlib import Path

from native_ms130_oracle import SQL as PRIOR_SQL, TYPES as PRIOR_TYPES, raw_bag as prior_raw, verify_view as prior_verify

SQL = (*PRIOR_SQL, Path(__file__).resolve().parents[1].joinpath('fixtures/w1g/query.sql').read_text(),
       'SELECT c.region, AVG(o.amount) FROM customers c JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region;',
       'SELECT c.region FROM customers c WHERE NULLIF(c.customer_id,0) NOT IN (SELECT NULLIF(o.customer_id,0) FROM orders o)')
TYPES = (*PRIOR_TYPES, ('text', 'bigint', 'numeric'), ('text', 'numeric'), ('text',))


def average(cents, count):
    """PostgreSQL numeric division's selected display scale and half-away rounding."""
    magnitude = abs(cents)
    if magnitude:
        digits = len(str(magnitude))
        exponent = digits - 3
        leading = exponent % 4 + 1
        first = magnitude // 10 ** (digits - leading) if digits >= leading else magnitude * 10 ** (leading - digits)
        weight = exponent // 4
    else:
        first = weight = 0
    divisor, divisor_weight = count, 0
    while divisor >= 10000:
        divisor //= 10000
        divisor_weight += 1
    scale = max(16 - 4 * (weight - divisor_weight - (first <= divisor)), 2)
    quotient, remainder = divmod(magnitude * 10 ** (scale - 2), count)
    quotient += 2 * remainder >= count
    digits = str(quotient).zfill(scale + 1)
    return ('-' if cents < 0 and quotient else '') + digits[:-scale] + '.' + digits[-scale:]


def raw_bag(query, customers, orders):
    if query <= 7:
        return prior_raw(query, customers, orders)
    if query == 10:
        keys = {key or None for _, key, _ in orders}
        return Counter((region,) for key, region in customers
                       if not keys or (key != 0 and None not in keys and key not in keys))
    groups = {}
    for cid, region in customers:
        for _, key, amount in orders:
            if cid == key:
                count, total = groups.get(region, (0, 0))
                groups[region] = (count + 1, total + amount)
    if query == 8:
        return Counter({(region, count, str(total)): 1 for region, (count, total) in groups.items()})
    if query == 9:
        return Counter({(region, average(total, count)): 1 for region, (count, total) in groups.items()})
    raise ValueError('unknown query')


def snapshot(sql, query, images):
    if type(query) is not int or query not in range(1, 11):
        raise ValueError('unknown query')
    types = TYPES[query - 1]
    names = [f'v{i}' for i in range(len(types))]
    cells = []
    for i, (name, typ) in enumerate(zip(names, types)):
        if typ != 'numeric':
            cells.append(name)
        elif query == 8:
            cells.append(f'({name} * 100)::bigint::text')
        elif query == 9:
            cells.append(f'{name}::text')
        else:
            cells.append(f'({name} * 100)::bigint')
    checks = ','.join(f'pg_typeof((SELECT {name} FROM q LIMIT 1))::text' for name in names)
    statement = f'''WITH q({','.join(names)}) AS ({SQL[query - 1].strip().removesuffix(';')})
        SELECT json_build_array(json_build_array({checks}),
          (SELECT coalesce(json_agg(json_build_array({','.join(cells)})), '[]'::json) FROM q),
          (SELECT coalesce(json_agg(json_build_array(customer_id,region)), '[]'::json) FROM customers),
          (SELECT coalesce(json_agg(json_build_array(order_id,customer_id,(amount*100)::bigint)), '[]'::json) FROM orders))'''
    actual_types, rows, customers, orders = json.loads(sql(statement))
    if actual_types != list(types):
        raise AssertionError('PostgreSQL output types differ')
    selected_customers = [row['C'] for row in images if 'C' in row]
    selected_orders = [row['O'] for row in images if 'O' in row]
    if Counter(map(tuple, customers)) != Counter(map(tuple, selected_customers)) or Counter(map(tuple, orders)) != Counter(map(tuple, selected_orders)):
        raise AssertionError('PostgreSQL source differs from selected images')
    pg, raw = Counter(map(tuple, rows)), raw_bag(query, selected_customers, selected_orders)
    if pg != raw:
        raise AssertionError(f'PostgreSQL and raw bags disagree: {pg!r} != {raw!r}')
    return pg


def verify_view(value, query, state, bag, generation=1, plan='scan'):
    if query <= 7:
        return prior_verify(value, query=query, generation=generation, plan=plan,
                            cut=state['cut'], sequence=state['sequence'], bag=bag)
    expected = {'generation': generation, 'plan': plan, 'cut': state['cut'], 'sequence': state['sequence'],
                'query': query, 'types': list(TYPES[query - 1]), 'scale': 2}
    if type(value) is not dict or set(value) != set(expected) | {'rows'} or any(type(value[k]) is not type(v) or value[k] != v for k, v in expected.items()):
        raise AssertionError(f'wrong view identity: {value!r}')
    rows = value['rows']
    if type(rows) is not list:
        raise AssertionError('invalid rows')
    result = Counter()
    cell_types = {8: (str, int, str), 9: (str, str), 10: (str,)}[query]
    for item in rows:
        if (type(item) is not list or len(item) != 2 or type(item[0]) is not list
                or len(item[0]) != len(cell_types) or type(item[1]) is not int or item[1] <= 0
                or any(type(cell) is not typ for cell, typ in zip(item[0], cell_types))):
            raise AssertionError(f'invalid weighted row: {item!r}')
        row = tuple(item[0])
        if row in result:
            raise AssertionError('duplicate weighted row')
        result[row] = item[1]
    if result != bag:
        raise AssertionError(f'view bag {result!r}, expected {bag!r}')


def subscribe(ask, client, state, query, bag):
    sequence, cut, xid = boundary(state)
    pin = ask('protect 1')
    expected = dict(status='protected', id=1, cut=cut, logical=1, physical=2,
                    sequence=sequence, xid=xid, mapping=1)
    if (not isinstance(pin, dict) or set(pin) != set(expected) | {'rows'}
            or any(type(pin[k]) is not type(v) or pin[k] != v for k, v in expected.items())
            or sorted(map(json.dumps, pin['rows'])) != sorted(json.dumps([*row, n]) for row, n in bag.items())):
        raise AssertionError('protected SQL cut mismatch')
    if ask('grant 0 1 1') != {'status': 'granted', 'revision': 1}:
        raise AssertionError('missing view grant')
    client.register(ask, query)
    client.unit(ask, state, bag, snapshot=True)
    client.ack(ask)
    return pin


def continue_subscription(ask, client, state, bag, pin):
    client.unit(ask, state, bag)
    client.ack(ask)
    if (ask('protected 1') != pin or ask('release 1') != {'status': 'released', 'id': 1}
            or client.call(ask, 'cancel', mutation=True) != {'status': 'cancelled'}):
        raise AssertionError('SQL pin or subscription lifecycle mismatch')
    client.record('ms140_sql_continued', pinned=pin['cut'], boundary=boundary(state))


def exercise(run, base, proof, query_id, direct):
    if type(query_id) is not int or query_id not in range(1, 11) or type(direct) is not bool:
        raise ValueError('invalid matrix selection')
    run.ms140_sql_gate = True
    run.ms140_target, run.ms140_sql, run.ms140_direct = 'view', SQL[query_id - 1], direct
    with TemporaryDirectory(prefix='ms140-sql-') as directory:
        with closing(ViewSubscription(0, run.ms140_credentials[0], directory, proof.record)) as client:
            return (exercise_direct if direct else exercise_cdc)(run, base, proof, query_id, client)


def exercise_cdc(run, base, proof, query_id, client):
    equal, record = base.equal, proof.record

    def view(ask, state, plan='scan', generation=1):
        bag = snapshot(run.sql, query_id, state['lineage']['images'])
        value = ask('view')
        verify_view(value, query_id, state, bag, generation, plan)
        record('ms140_sql_view', query=query_id, direct=False, cut=state['cut'],
               sequence=state['sequence'], plan=plan, rows=value['rows'])
        return bag

    def control(ask, command, status):
        equal(ask(command)['status'], status)

    def change(ask, state, sql, keys):
        state = run.change(state, sql, keys)
        run.observe(ask, state)
        view(ask, state, 'indexed', 2)
        return state

    with run.process('init', fault='manual', kill=True) as (ask, _):
        ready = ask()
        state = run.snapshot()
        equal(ready, {'ready': state['cut']})
        run.observe(ask, state)
        control(ask, f"build 1 0 {state['cut']}", 'pending')
        control(ask, 'verify 1', 'verified')
        control(ask, f"activate 1 {state['cut']}", 'active')
        view(ask, state)
        control(ask, f"build 2 1 {state['cut']}", 'pending')
        control(ask, 'verify 2', 'verified')
        control(ask, f"activate 2 {state['cut']}", 'active')
        view(ask, state, 'indexed', 2)
        state = change(ask, state, "UPDATE customers SET region='South' WHERE customer_id=1; UPDATE orders SET amount=25 WHERE order_id=102; INSERT INTO orders VALUES (104,2,4); DELETE FROM orders WHERE order_id=103;", [('C', 1), ('O', 102), ('O', 104), ('O', 103)])
        state = change(ask, state, base.B + 'INSERT INTO orders VALUES (103,2,7);', [('C', 1), ('O', 102), ('O', 104), ('O', 103)])
        state = change(ask, state, "INSERT INTO customers VALUES (0,'Zero'); INSERT INTO orders VALUES (105,0,0); INSERT INTO orders VALUES (106,1,10);", [('C', 0), ('O', 105), ('O', 106)])
        pin = subscribe(ask, client, state, query_id, snapshot(run.sql, query_id, state['lineage']['images']))
    start = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    proof.require(time.monotonic_ns() - start <= 20_000_000_000, 'cold inspection deadline')
    run.drain()
    observed_view, lifecycle = observed.pop('view'), observed.pop('lifecycle')
    proof.verify_inspection(observed, state, run.count)
    equal(lifecycle['status'], 'active')
    equal(lifecycle['protection'], dict(pin_cut=state['cut'], cuts=[state['cut']],
                                        acknowledged=[state['cut'], None, None]))
    verify_view(observed_view, query_id, state, snapshot(run.sql, query_id, state['lineage']['images']), 2, 'indexed')
    proof.drain_process(run, expected_files=0, expected_continuation='Low', expected_ready_tail=896, allow_prior_expiring=True)
    time.sleep(1.2)
    with run.process(fault='manual') as (ask, _):
        equal(ask(), {'ready': state['cut']})
        run.observe(ask, state)
        before = view(ask, state, 'indexed', 2)
        # This update must alter every selected definition, proving future state survived recovery.
        state = change(ask, state, "UPDATE customers SET region='West' WHERE customer_id=1; UPDATE orders SET customer_id=9, amount=11 WHERE order_id=106; DELETE FROM orders WHERE order_id=102; DELETE FROM orders WHERE order_id=105; INSERT INTO customers VALUES (3,'Green');", [('C', 1), ('O', 106), ('O', 102), ('O', 105), ('C', 3)])
        after = snapshot(run.sql, query_id, state['lineage']['images'])
        proof.require(before != after, 'continuation did not distinguish recovery')
        continue_subscription(ask, client, state, after, pin)
        if query_id == 10:
            state = change(ask, state, 'DELETE FROM orders WHERE order_id=101; DELETE FROM orders WHERE order_id=103; DELETE FROM orders WHERE order_id=106;', [('O', 101), ('O', 103), ('O', 106)])
            empty = snapshot(run.sql, query_id, state['lineage']['images'])
            proof.require(('Zero',) in empty, 'NULL left key absent for empty input')
            state = change(ask, state, 'INSERT INTO orders VALUES (107,9,1);', [('O', 107)])
            state = change(ask, state, 'INSERT INTO orders VALUES (108,2,1);', [('O', 108)])
            state = change(ask, state, 'DELETE FROM orders WHERE order_id=108;', [('O', 108)])
            state = change(ask, state, 'INSERT INTO orders VALUES (109,0,1);', [('O', 109)])
            proof.require(not snapshot(run.sql, query_id, state['lineage']['images']), 'NULL witness failed')
            state = change(ask, state, 'DELETE FROM orders WHERE order_id=109;', [('O', 109)])
            state = change(ask, state, 'DELETE FROM orders WHERE order_id=107;', [('O', 107)])


def exercise_direct(run, base, proof, query, client):
    """Apply the same transactions to direct input and an independent SQL side oracle."""
    equal = base.equal
    sequence = 0
    token = last_request = last_reply = None

    def state(cut):
        customers, orders = json.loads(run.sql('''SELECT json_build_array(
          (SELECT coalesce(json_agg(json_build_array(customer_id,region)), '[]'::json) FROM customers),
          (SELECT coalesce(json_agg(json_build_array(order_id,customer_id,(amount*100)::bigint)), '[]'::json) FROM orders))'''))
        return {'cut': cut, 'sequence': cut, 'lineage': {'receipt': [cut, 1, []], 'images':
                [{'C': row} for row in customers] + [{'O': row} for row in orders]}}

    def check(ask, current, generation=2, plan='indexed'):
        bag = snapshot(run.sql, query, current['lineage']['images'])
        value = ask('view')
        verify_view(value, query, current, bag, generation, plan)
        proof.record('ms140_sql_view', query=query, direct=True, cut=current['cut'],
                     sequence=current['sequence'], plan=plan, rows=value['rows'])
        return bag

    def write(ask, operations, sql=None):
        nonlocal sequence, last_request, last_reply
        sequence += 1
        last_request = f'direct write {token} {sequence} ' + json.dumps(operations, separators=(',', ':'))
        reply = last_reply = ask(last_request)
        if (type(reply) is not dict or reply.get('status') != 'accepted'
                or type(reply.get('cut')) is not int or reply['cut'] != sequence + 1
                or type(reply.get('token')) is not str or not reply['token']):
            raise AssertionError('direct write was not durably accepted')
        status = ask(f'direct status {token}')
        if (type(status) is not dict or status.get('generation_token') != token
                or status.get('floor') != sequence or status.get('cut') != reply['cut']
                or status.get('last_token') != reply['token']):
            raise AssertionError('direct status does not confirm the write')
        if sql:
            base.commit(run.sql, sql)
        return state(reply['cut'])

    def row(op, table, id, **values):
        return dict(op=op, table=table, id=id, **values)

    with run.process('init', fault='manual', kill=True) as (ask, _):
        ready = ask()
        if type(ready) is not dict or ready.get('ready') != 1 or type(ready.get('generation_token')) is not str:
            raise AssertionError('invalid direct ready')
        token = ready['generation_token']
        current = write(ask, [row('insert','customers',1,region='North'), row('insert','customers',2,region='South'),
                              row('insert','orders',101,customer_id=1,amount=1000), row('insert','orders',102,customer_id=1,amount=2000),
                              row('insert','orders',103,customer_id=2,amount=700)])
        for command, status in ((f"build 1 0 {current['cut']}", 'pending'), ('verify 1', 'verified'),
                                (f"activate 1 {current['cut']}", 'active')):
            equal(ask(command)['status'], status)
        check(ask, current, 1, 'scan')
        for command, status in ((f"build 2 1 {current['cut']}", 'pending'), ('verify 2', 'verified'),
                                (f"activate 2 {current['cut']}", 'active')):
            equal(ask(command)['status'], status)
        check(ask, current)
        current = write(ask, [row('update','customers',1,region='South'), row('update','orders',102,customer_id=1,amount=2500),
                              row('insert','orders',104,customer_id=2,amount=400), row('delete','orders',103)],
                        "UPDATE customers SET region='South' WHERE customer_id=1; UPDATE orders SET amount=25 WHERE order_id=102; INSERT INTO orders VALUES (104,2,4); DELETE FROM orders WHERE order_id=103;")
        check(ask, current)
        current = write(ask, [row('update','customers',1,region='North'), row('update','orders',102,customer_id=1,amount=2000),
                              row('delete','orders',104), row('insert','orders',103,customer_id=2,amount=700)],
                        base.B + 'INSERT INTO orders VALUES (103,2,7);')
        check(ask, current)
        current = write(ask, [row('insert','customers',0,region='Zero'), row('insert','orders',105,customer_id=0,amount=0),
                              row('insert','orders',106,customer_id=1,amount=1000)],
                        "INSERT INTO customers VALUES (0,'Zero'); INSERT INTO orders VALUES (105,0,0); INSERT INTO orders VALUES (106,1,10);")
        pin = subscribe(ask, client, current, query, check(ask, current))
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    run.drain()
    equal(observed['cut'], current['cut'])
    equal(observed['sequence'], current['sequence'])
    expected_images = Counter(json.dumps(x, sort_keys=True) for x in current['lineage']['images'])
    equal(Counter(json.dumps(x, sort_keys=True) for x in observed['lineage']['images']), expected_images)
    equal(observed['lifecycle']['status'], 'active')
    equal(observed['lifecycle']['protection'], dict(pin_cut=current['cut'], cuts=[current['cut']],
                                                   acknowledged=[current['cut'], None, None]))
    verify_view(observed['view'], query, current, snapshot(run.sql, query, current['lineage']['images']), 2, 'indexed')
    proof.drain_process(run, expected_files=0, expected_continuation='Low', expected_ready_tail=896, allow_prior_expiring=True)
    time.sleep(1.2)
    with run.process(fault='manual') as (ask, _):
        ready = ask()
        equal(ready['ready'], current['cut'])
        equal(ready['generation_token'], token)
        equal(ask(last_request), dict(last_reply, replayed=True))
        equal(ask(last_request.replace('Zero', 'Mismatch')), {'error': 'conflicting identity'})
        restored = ask(f'direct status {token}')
        equal((restored['last_token'], restored['floor'], restored['cut']),
              (last_reply['token'], sequence, current['cut']))
        proof.record('ms140_direct_replay', query=query, floor=sequence, cut=current['cut'])
        before = check(ask, current)
        current = write(ask, [row('update','customers',1,region='West'), row('update','orders',106,customer_id=9,amount=1100),
                              row('delete','orders',102), row('delete','orders',105), row('insert','customers',3,region='Green')],
                        "UPDATE customers SET region='West' WHERE customer_id=1; UPDATE orders SET customer_id=9, amount=11 WHERE order_id=106; DELETE FROM orders WHERE order_id=102; DELETE FROM orders WHERE order_id=105; INSERT INTO customers VALUES (3,'Green');")
        after = check(ask, current)
        proof.require(before != after, 'continuation did not distinguish recovery')
        continue_subscription(ask, client, current, after, pin)
        if query == 10:
            steps = [
                ([row('delete','orders',i) for i in (101,103,106)], 'DELETE FROM orders WHERE order_id IN (101,103,106);'),
                ([row('insert','orders',107,customer_id=9,amount=100)], 'INSERT INTO orders VALUES (107,9,1);'),
                ([row('insert','orders',108,customer_id=2,amount=100)], 'INSERT INTO orders VALUES (108,2,1);'),
                ([row('delete','orders',108)], 'DELETE FROM orders WHERE order_id=108;'),
                ([row('insert','orders',109,customer_id=0,amount=100)], 'INSERT INTO orders VALUES (109,0,1);'),
                ([row('delete','orders',109)], 'DELETE FROM orders WHERE order_id=109;'),
                ([row('delete','orders',107)], 'DELETE FROM orders WHERE order_id=107;'),
            ]
            for index, (operations, sql) in enumerate(steps):
                current = write(ask, operations, sql)
                bag = check(ask, current)
                if index in (0, 6):
                    proof.require(('Zero',) in bag, 'NULL left key absent for empty input')
                if index == 4:
                    proof.require(not bag, 'NULL right witness failed')
