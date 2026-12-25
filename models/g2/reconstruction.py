"""Check directed Quint histories against a separate transaction replay."""

import json
from pathlib import Path

# Each transaction lists only touched keys. None deletes an entry.
TRANSACTIONS = (
    {"a": 1, "b": 2},
    {"c": 3},
    {"a": 2, "b": None},
    {"a": None, "c": 1},
    {"a": 1, "b": 3},
)


def replay(cut):
    rows = {}
    for changes in TRANSACTIONS[:cut]:
        for key, value in changes.items():
            if value is None:
                del rows[key]
            else:
                rows[key] = value
    return {key: rows.get(key, 0) for key in "abc"}


def decode(value):
    return int(value["#bigint"]) if "#bigint" in value else value


def check(name, schedule):
    path = Path(f"reconstruction-{name}Test.json")
    states = json.loads(path.read_text(encoding="utf-8"), object_hook=decode)["states"]
    cut = feedback = 0
    print(f"[{name}]")
    for item, event in zip(states, schedule.split(), strict=True):
        state = item["s"]
        if event == "commit":
            cut += 1
        if event == "ack":
            feedback = cut
        phase = {"prepare": "pending", "commit": "durable", "crash": "down"}.get(event, "ready")
        expected = dict(phase=phase, cut=cut, effects=cut, feedback=feedback, remote=replay(cut))
        if phase == "ready":
            expected.update(warm=replay(cut), confirmed=cut)
        if phase == "pending":
            expected.update(staged=replay(cut + 1))
        for field, value in expected.items():
            if state[field] != value:
                raise ValueError(f"{name} {event} cut {cut}: {field} expected {value}, got {state[field]}")
        rows = " ".join(str(state["remote"][key]) for key in "abc")
        print(event, cut, feedback, rows)


write = "prepare commit confirm "
check("full", "init " + write * 5 + "ack crash recover")
check("lost", "init " + write * 2 + "prepare commit crash recover retry ack")
check("absent", "init " + write + "prepare crash recover stale " + write)
