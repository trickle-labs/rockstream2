#!/usr/bin/env python3
"""Reject unreviewed workspace dependencies, including transitive paths."""
import copy
import json
import subprocess
import sys

# Each workspace crate lists every workspace crate it may reach, directly or not.
ALLOWED = {"g1-verify": {"rock-core", "rock-algebra", "rock-engine", "rock-sql", "rock-meta", "rock-runtime", "w1g-oracle"}, "rock-core": set(), "rock-sql": {"rock-core", "rock-algebra"}, "rock-algebra": {"rock-core"}, "rock-engine": {"rock-core", "rock-algebra"}, "rock-meta": {"rock-core"}, "rock-runtime": {"rock-core", "rock-algebra", "rock-engine", "rock-meta", "rock-sql", "w1g-oracle"}, "rock-server": {"rock-core", "rock-meta", "rock-runtime", "rock-algebra", "rock-engine", "rock-sql", "w1g-oracle"}, "rock-cli": {"rock-core", "rock-algebra", "rock-engine", "rock-meta", "rock-runtime", "rock-server", "rock-sql", "w1g-oracle"}, "w1g-oracle": set(), "w1g-kernel": {"w1g-oracle"}, "g2-memory-ledger": set()}


def valid(packages, nodes, workspace, allowed):
    names = {p["id"]: p["name"] for p in packages}
    if {names[i] for i in workspace} != allowed.keys():
        return False
    edges = {node["id"]: node["dependencies"] for node in nodes}
    if not set(workspace) <= edges.keys():
        return False
    for start in workspace:
        seen = set()
        pending = list(edges[start])
        while pending:
            node = pending.pop()
            if node in seen:
                continue
            seen.add(node)
            if node not in edges:
                return False
            pending.extend(edges[node])
        if {names[i] for i in seen if i in workspace} - allowed[names[start]]:
            return False
    return True


# All-feature, all-target reachability is conservative: it is not a particular build.
SEMANTIC = {"rock-core", "rock-algebra", "rock-engine", "rock-sql"}
VERIFICATION = {"g1-verify", "w1g-oracle"}
INFRASTRUCTURE = {"slatedb", "object_store", "tokio", "pgwire"}


def production_violation(packages, nodes, workspace):
    names = {p["id"]: p["name"] for p in packages}
    if len(names) != len(packages):
        raise ValueError("duplicate package ID")
    graph = {}
    for node in nodes:
        edges = []
        for dep in node["deps"]:
            kinds = dep["dep_kinds"]
            if not kinds or any(
                k["kind"] not in (None, "dev", "build")
                or not (k["target"] is None or isinstance(k["target"], str))
                for k in kinds
            ):
                raise ValueError("unknown or malformed dependency kinds")
            if dep["pkg"] not in names:
                raise ValueError("dependency refers to unknown package")
            selected = [k["kind"] for k in kinds if k["kind"] != "dev"]
            if selected:
                edges.append((dep["pkg"], "normal" if None in selected else "build"))
        if set(node["dependencies"]) != {dep["pkg"] for dep in node["deps"]}:
            raise ValueError("inconsistent dependency graph")
        if node["id"] in graph or node["id"] not in names:
            raise ValueError("duplicate or unknown resolve node")
        graph[node["id"]] = edges
    if set(graph) != set(names):
        raise ValueError("missing resolve node or package")
    for start in sorted(workspace):
        root = names[start]
        if root in VERIFICATION or root == "w1g-kernel":
            continue
        seen = {start}
        pending = [(start, root)]
        while pending:
            current, path = pending.pop()
            for target, kind in graph[current]:
                name = names[target]
                next_path = f"{path} -[{kind}]-> {name}"
                if target in workspace and name in VERIFICATION:
                    return f"production dependency on verification crate: {next_path}"
                if root in SEMANTIC and target not in workspace and name in INFRASTRUCTURE:
                    return f"semantic kernel infrastructure dependency: {next_path}"
                if target not in seen:
                    seen.add(target)
                    pending.append((target, next_path))
    return None


if __name__ == "__main__":
    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--locked", "--all-features", "--format-version", "1"]))
    packages = metadata["packages"]
    nodes = metadata["resolve"]["nodes"]
    workspace = set(metadata["workspace_members"])
    for package in packages:
        if package["id"] not in workspace and package["source"] is None:
            sys.exit("path dependency is not a workspace member")
    if not valid(packages, nodes, workspace, ALLOWED):
        sys.exit("disallowed or unregistered workspace dependency")
    try:
        violation = production_violation(packages, nodes, workspace)
    except (KeyError, TypeError, ValueError) as error:
        sys.exit(f"invalid Cargo dependency graph: {error}")
    if violation:
        sys.exit(violation)
    # Exercise a prohibited edge and a path hidden behind an external dependency.
    synthetic_packages = [{"id": "a", "name": "a"}, {"id": "b", "name": "b"}, {"id": "x", "name": "external"}]
    synthetic_nodes = [{"id": "a", "dependencies": ["b"]}, {"id": "b", "dependencies": []}, {"id": "x", "dependencies": []}]
    synthetic_allowed = {"a": set(), "b": set()}
    if valid(synthetic_packages, synthetic_nodes, {"a", "b"}, synthetic_allowed):
        sys.exit("direct dependency negative control was not detected")
    mutant = copy.deepcopy(synthetic_nodes)
    mutant[0]["dependencies"] = ["x"]
    mutant[2]["dependencies"] = ["b"]
    if valid(synthetic_packages, mutant, {"a", "b"}, synthetic_allowed):
        sys.exit("transitive dependency negative control was not detected")
    print("dependency policy and direct/transitive negative controls passed")
