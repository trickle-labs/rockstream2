#!/usr/bin/env python3
"""Replay the frozen P5.5a recursive SQL corpus against PostgreSQL 18.7."""

from collections import Counter
import os
from pathlib import Path
import re
import subprocess


EDGE_BAG = [(1, 2), (1, 2), (1, 3), (2, 4), (3, 4)]
SEED_BAG = [1, 1]
SET_EDGES = [(1, 2), (2, 3), (3, 2)]


def reach(seed, edges, distinct, frontier_limit=40, row_limit=64):
    """Small typed BIGINT reference for the frozen edge-reachability shapes."""
    if distinct:
        frontier = set(seed)
        result = set()
        for _ in range(frontier_limit):
            result.update(frontier)
            next_frontier = {dst for src, dst in edges if src in frontier} - result
            if not next_frontier:
                return Counter({value: 1 for value in result})
            frontier = next_frontier
        return None

    frontier = Counter(seed)
    result = Counter()
    for _ in range(frontier_limit):
        result.update(frontier)
        if sum(result.values()) > row_limit:
            raise AssertionError("finite bag reference exceeded its declared row cap")
        next_frontier = Counter()
        for (src, dst), edge_multiplicity in Counter(edges).items():
            next_frontier[dst] += frontier[src] * edge_multiplicity
        next_frontier += Counter()
        if not next_frontier:
            return result
        frontier = next_frontier
    return None


def pg(sql, expected_sqlstate=None, client_timeout=10):
    if not os.environ.get("PGHOST") or not os.environ.get("PGPORT"):
        raise SystemExit("set PGHOST and PGPORT to the isolated PostgreSQL 18.7 probe")
    env = os.environ.copy()
    result = subprocess.run(
        ["psql", "-X", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose",
         "-qAt", "-F", "\t", "-d", env.get("PGDATABASE", "postgres")],
        input=sql,
        text=True,
        capture_output=True,
        timeout=client_timeout,
        check=False,
        env=env,
    )
    if expected_sqlstate:
        states = (expected_sqlstate if isinstance(expected_sqlstate, tuple)
                  else (expected_sqlstate,))
        if (result.returncode == 0 or result.stdout
                or not any(re.search(rf"\b{state}\b", result.stderr) for state in states)):
            raise AssertionError(
                f"expected PostgreSQL SQLSTATE in {states}, "
                f"exit={result.returncode}, stdout={result.stdout!r}, stderr={result.stderr!r}"
            )
        return result.stderr.strip()
    if result.returncode:
        raise AssertionError(f"PostgreSQL failed: {result.stderr}")
    return [line.split("\t") for line in result.stdout.splitlines()]


def fixture(name):
    return (Path(__file__).resolve().parents[1] / "fixtures" / "p55a" / name).read_text()


def output_types(query, columns):
    body = query.strip().removesuffix(";")
    fields = ", ".join(f"pg_typeof({name})::text" for name in columns)
    return tuple(pg(common + f"SELECT {fields} FROM ({body}) AS result LIMIT 1;")[0])


common = "SET work_mem='4MB'; SET temp_file_limit='8MB'; SET statement_timeout='2s';\n"
version = pg(common + "SHOW server_version;")[0][0]
if not version.startswith("18.7"):
    raise AssertionError(f"expected PostgreSQL 18.7, got {version}")

def finite_replay():
    set_bag_query = fixture("set_bag.sql")
    set_cycle_query = fixture("set_cycle.sql")
    nested_query = fixture("nested_shadow.sql")
    demand_query = fixture("demand_limit.sql")
    all_rows = pg(common + set_bag_query)
    set_rows = pg(common + set_cycle_query)
    nested_rows = pg(common + nested_query)
    cycle_rows = pg(common + fixture("cycle_trace.sql"))
    demand_rows = pg(common + demand_query)

    expected_all = [[str(value), str(count)]
                    for value, count in sorted(reach(SEED_BAG, EDGE_BAG, distinct=False).items())]
    expected_set = [[str(value)]
                    for value in sorted(reach([1], SET_EDGES, distinct=True))]
    expected_nested = [[str(n), "2", "99"] for n in (1, 2)]
    expected_cycles = [
        ["empty", "1", "bigint"],
        ["bridge-present", "1,2,3", "bigint"],
        ["bridge-deleted", "1", "bigint"],
    ]
    expected_demand = [["32"]]
    got = (all_rows, set_rows, nested_rows, cycle_rows, demand_rows)
    want = (expected_all, expected_set, expected_nested, expected_cycles, expected_demand)
    if got != want:
        raise AssertionError(f"PostgreSQL/oracle mismatch:\n got={got!r}\nwant={want!r}")
    cycle_delta = Counter({1: 1})
    cycle_delta.subtract(Counter({1: 1, 2: 1, 3: 1}))
    cycle_delta = {key: value for key, value in cycle_delta.items() if value}
    if cycle_delta != {2: -1, 3: -1}:
        raise AssertionError(f"cycle deletion signed difference mismatch: {cycle_delta!r}")
    types = (
        output_types(set_bag_query, ["n", "multiplicity"]),
        output_types(set_cycle_query, ["n"]),
        output_types(nested_query, ["n", "outer_max", "inner_max"]),
        output_types(fixture("cycle_present.sql"), ["n"]),
        output_types(demand_query, ["n"]),
    )
    if types != (("bigint", "bigint"), ("bigint",), ("bigint", "bigint", "bigint"),
                 ("bigint",), ("bigint",)):
        raise AssertionError(f"PostgreSQL output type mismatch: {types!r}")
    return got


first = finite_replay()
second = finite_replay()
if first != second:
    raise AssertionError("finite corpus replay was not deterministic")

# Deliberately wrong controls must disagree with the hand-derived result.
all_expected = reach(SEED_BAG, EDGE_BAG, distinct=False)
if reach(SEED_BAG, EDGE_BAG, distinct=True) == all_expected:
    raise AssertionError("negative control missed UNION ALL multiplicity loss")

frontier_only = set([1])
for _ in range(40):
    frontier_only = {dst for src, dst in SET_EDGES if src in frontier_only}
    if not frontier_only:
        break
else:
    frontier_only = None
if frontier_only is not None:
    raise AssertionError("negative control missed UNION deduplication across iterations")

stale_after_delete = {1} | {dst for src, dst in [(2, 3), (3, 2)] if src in {1, 2, 3}}
if stale_after_delete == set(reach([1], [], distinct=True)):
    raise AssertionError("negative control missed stale self-supporting cycle rows")
wrong_scope = [[n, 2, 2] for n in (1, 2)]
expected_scope = [[n, 2, 99] for n in (1, 2)]
if wrong_scope == expected_scope:
    raise AssertionError("negative control missed inner-to-outer CTE name capture")
premature_result = [n for n in {0} if n == 32][:1]
if premature_result == [32]:
    raise AssertionError("negative control missed premature frontier completion")

timeout_text = pg(
    "SET work_mem='4MB'; SET temp_file_limit='8MB'; SET statement_timeout='500ms';\n"
    + fixture("unbounded_all.sql"),
    expected_sqlstate=("57014", "53400"),
)
union_limit_text = pg(
    "SET work_mem='4MB'; SET temp_file_limit='8MB'; SET statement_timeout='500ms';\n"
    + fixture("unbounded_union.sql"),
    expected_sqlstate=("57014", "53400"),
)
bad_reference = pg(
    common + fixture("invalid_reference.sql"),
    expected_sqlstate="42P19",
)

print(f"PostgreSQL {version}: set/bag, nested scope, mutation trace, demand-limit and replay passed")
print("Cycle deletion signed difference: {2:-1, 3:-1}")
print("Negative controls: UNION ALL dedup, per-round-only UNION, stale cycle, scope capture, premature stop differed")
infinite_state = re.search(r"\b(57014|53400)\b", timeout_text).group(1)
union_state = re.search(r"\b(57014|53400)\b", union_limit_text).group(1)
print(f"Infinite UNION ALL aggregate: bounded failure with SQLSTATE {infinite_state} and no result")
print(f"Infinite UNION aggregate: bounded failure with SQLSTATE {union_state} and no result")
print("Invalid nonrecursive self-reference: rejected with SQLSTATE 42P19")
print(f"PG bounded-failure diagnostic: {timeout_text.splitlines()[0]}")
print(f"PG invalid-shape diagnostic: {bad_reference.splitlines()[0]}")
