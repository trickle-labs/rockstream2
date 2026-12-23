"""Independent SQL oracle for the two fixed MS-120 COUNT definitions."""
import json


def snapshot(sql):
    """Read both bags in one PostgreSQL statement and hence one source snapshot."""
    result = json.loads(sql("""
        SELECT json_build_array(
            (SELECT coalesce(json_object_agg(region, n), '{}'::json) FROM (
                SELECT c.region, COUNT(*) AS n FROM customers c JOIN orders o
                ON c.customer_id=o.customer_id GROUP BY c.region
            ) AS counts),
            (SELECT coalesce(json_object_agg(region, n), '{}'::json) FROM (
                SELECT c.region, COUNT(*) AS n FROM customers c JOIN orders o
                ON c.customer_id=o.customer_id WHERE o.amount > 0 GROUP BY c.region
            ) AS positive_counts)
        )
    """))
    if type(result) is not list or len(result) != 2:
        raise AssertionError(f"invalid PostgreSQL snapshot: {result!r}")
    for counts in result:
        _check_counts(counts)
    return tuple(result)


def _check_counts(counts):
    if (type(counts) is not dict or any(type(k) is not str or type(v) is not int or v <= 0
                                        for k, v in counts.items())):
        raise AssertionError(f"invalid count bag: {counts!r}")


def verify_view(value, *, generation, plan, cut, sequence, counts):
    """Reject anything other than the exact expected view response and identity."""
    if generation is None:
        if type(value) is not dict or value != {"error": "absent"}:
            raise AssertionError(f"expected absent view, got {value!r}")
        return
    if (type(generation) is not int or type(cut) is not int or type(sequence) is not int
            or type(plan) is not str or plan not in ("scan", "indexed")):
        raise AssertionError("invalid expected view identity")
    _check_counts(counts)
    if type(value) is not dict or set(value) != {"generation", "plan", "cut", "sequence", "rows"}:
        raise AssertionError(f"invalid view response: {value!r}")
    if (type(value["generation"]) is not int or type(value["cut"]) is not int
            or type(value["sequence"]) is not int or type(value["plan"]) is not str):
        raise AssertionError(f"invalid view identity: {value!r}")
    _check_counts(value["rows"])
    expected = {"generation": generation, "plan": plan, "cut": cut,
                "sequence": sequence, "rows": counts}
    if value != expected:
        raise AssertionError(f"got {value!r}, expected {expected!r}")
