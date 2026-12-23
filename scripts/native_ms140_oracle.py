"""Independent raw-image check of the PostgreSQL sales bag at each cut."""
from collections import Counter


def sales(state):
    customers = {row['C'][0]: row['C'][1] for row in state['lineage']['images'] if 'C' in row}
    totals = {}
    for row in state['lineage']['images']:
        if 'O' in row:
            _, customer, amount = row['O']
            if customer in customers:
                region = customers[customer]
                count, cents = totals.get(region, (0, 0))
                totals[region] = (count + 1, cents + amount)
    raw = Counter({(region, count, str(cents)): 1 for region, (count, cents) in totals.items()})
    sql = Counter(tuple(row) for row in state['sales']['rows'])
    if raw != sql:
        raise AssertionError('raw images disagree with PostgreSQL sales')
    return dict(raw)


def boundary(state):
    return state['sequence'], state['cut'], state['lineage']['receipt'][1]
