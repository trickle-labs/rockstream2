"""Project Quint ITF witnesses to the observable DurableAdmission call boundaries."""

import json
from pathlib import Path
import sys


def project(path):
    states = iter(json.loads(path.read_text())["states"])
    for state in states:
        op = state["event"]
        if state["reply"] == "lost":
            # The caller sees only the return after the internal refresh.
            state = next(states)
            if state["event"] not in ("resolve", "unreadable"):
                raise ValueError(f"unexpected reconciliation in {path}")
            if state["event"] == "unreadable":
                op = op.replace("lose", "blind")
        fields = ("rev", "owner", "pendingKey", "staged", "publisher", "publishedKey",
                  "effects", "input", "headId", "lastParent")
        print(op, state["reply"], *(state[k]["#bigint"] for k in fields))


for name in ("chain", "takeover", "reservation", "publication", "corruption"):
    print(f"# {name}")
    project(Path(sys.argv[1]) / f"{name}Test.json")

for seed in range(557, 561):
    print(f"# seed{seed}")
    name = "generatedTest" if seed == 557 else f"seed{seed}"
    project(Path(sys.argv[1]) / f"{name}.json")
