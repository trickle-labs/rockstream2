"""Independent PostgreSQL and raw-bag oracles for the seven MS-130 definitions."""
import json
from collections import Counter

SQL = (
    'SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON c.customer_id = o.customer_id;',
    'SELECT c.customer_id, c.region, o.amount FROM customers c LEFT OUTER JOIN orders o ON NULLIF(c.customer_id, 0) = NULLIF(o.customer_id, 0);',
    'SELECT DISTINCT NULLIF(o.customer_id, 0) FROM orders o;',
    'SELECT c.region FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE NULLIF(o.customer_id, 0) = NULLIF(c.customer_id, 0));',
    'SELECT c.region FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE NULLIF(o.customer_id, 0) = NULLIF(c.customer_id, 0));',
    'SELECT NULLIF(o.customer_id, 0), MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o GROUP BY NULLIF(o.customer_id, 0);',
    'SELECT MIN(NULLIF(o.amount, 0)), MAX(NULLIF(o.amount, 0)) FROM orders o;',
)
TYPES = (('bigint', 'text', 'numeric'), ('bigint', 'text', 'numeric'),
         ('bigint',), ('text',), ('text',), ('bigint', 'numeric', 'numeric'),
         ('numeric', 'numeric'))


def raw_bag(query, customers, orders):
    """Inputs are [id, region] and [order_id, customer_id, cents]."""
    if query in (1, 2):
        rows = []
        for cid, region in customers:
            matches = [amount for _, key, amount in orders if key == cid and (query == 1 or cid != 0)]
            rows.extend((cid, region, amount) for amount in matches) if matches else rows.append((cid, region, None))
        return Counter(rows)
    if query == 3:
        return Counter({(key if key else None,): 1 for _, key, _ in orders})
    if query in (4, 5):
        return Counter((region,) for cid, region in customers
                       if (cid != 0 and any(key == cid for _, key, _ in orders)) == (query == 4))
    groups = {}
    for _, key, amount in orders:
        groups.setdefault(key if key else None, []).append(amount if amount else None)
    def extrema(values):
        nonnull = [value for value in values if value is not None]
        return (min(nonnull), max(nonnull)) if nonnull else (None, None)
    if query == 6:
        return Counter({(key, *extrema(values)): 1 for key, values in groups.items()})
    if query == 7:
        return Counter({extrema([v for values in groups.values() for v in values]): 1})
    raise ValueError('unknown query')


def snapshot(sql, query):
    """Read original SQL, its actual types and the raw source rows in one snapshot."""
    if type(query) is not int or query not in range(1, 8):
        raise ValueError('unknown query')
    types = TYPES[query - 1]
    names = [f'v{i}' for i in range(len(types))]
    columns = ','.join(names)
    cells = ','.join(f'({name} * 100)::bigint' if typ == 'numeric' else name
                     for name, typ in zip(names, types))
    type_checks = ','.join(f"pg_typeof((SELECT {name} FROM q LIMIT 1))::text" for name in names)
    statement = f'''WITH q({columns}) AS ({SQL[query - 1][:-1]})
        SELECT json_build_array(
          json_build_array({type_checks}),
          (SELECT coalesce(json_agg(json_build_array({cells})), '[]'::json) FROM q),
          (SELECT coalesce(json_agg(json_build_array(customer_id,region)), '[]'::json) FROM customers),
          (SELECT coalesce(json_agg(json_build_array(order_id,customer_id,(amount*100)::bigint)), '[]'::json) FROM orders))'''
    actual_types, rows, customers, orders = json.loads(sql(statement))
    if actual_types != list(types):
        raise AssertionError(f'PostgreSQL types {actual_types!r}, expected {types!r}')
    pg = Counter(map(tuple, rows))
    raw = raw_bag(query, customers, orders)
    if pg != raw:
        raise AssertionError(f'PostgreSQL and raw bags disagree: {pg!r} != {raw!r}')
    return pg


def verify_view(value, *, query, generation, plan, cut, sequence, bag):
    if generation is None:
        if value != {'error': 'absent'}:
            raise AssertionError(f'expected absent view: {value!r}')
        return
    keys = {'generation', 'plan', 'cut', 'sequence', 'query', 'types', 'scale', 'rows'}
    if type(value) is not dict or set(value) != keys:
        raise AssertionError(f'invalid view response: {value!r}')
    if (type(value['generation']) is not int or type(value['cut']) is not int
            or type(value['sequence']) is not int or type(value['query']) is not int
            or type(value['scale']) is not int or type(value['plan']) is not str
            or [value['generation'], value['plan'], value['cut'], value['sequence'], value['query'], value['types'], value['scale']]
               != [generation, plan, cut, sequence, query, list(TYPES[query - 1]), 2]):
        raise AssertionError(f'wrong view identity or types: {value!r}')
    rows = value['rows']
    if type(rows) is not list:
        raise AssertionError('invalid bag')
    result = Counter()
    for item in rows:
        if type(item) is not list or len(item) != 2 or type(item[0]) is not list or len(item[0]) != len(TYPES[query - 1]) or type(item[1]) is not int or item[1] <= 0:
            raise AssertionError(f'invalid weighted row: {item!r}')
        for cell, typ in zip(item[0], TYPES[query - 1]):
            if cell is not None and type(cell) is not (str if typ == 'text' else int):
                raise AssertionError(f'invalid cell: {cell!r}')
        row = tuple(item[0])
        if row in result:
            raise AssertionError(f'duplicate weighted row: {row!r}')
        result[row] = item[1]
    if result != bag:
        raise AssertionError(f'view bag {result!r}, expected {bag!r}')
