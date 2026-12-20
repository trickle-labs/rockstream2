"""Map the live binary's three kill sites to relative source cuts in Quint ITF."""

import json
from pathlib import Path

traces = {}
for fault in ("before", "after", "pending"):
    trace = json.loads(Path(f"native-{fault}Test.json").read_text())
    states = [step["s"] for step in trace["states"]]
    [stop] = [i for i, state in enumerate(states) if state["phase"] == "stopped"]
    traces[fault] = {
        "feedback": int(states[stop]["feedback"]["#bigint"]),
        "reopen": int(states[stop + 1]["confirmed"]["#bigint"]),
        "resume": int(states[-1]["feedback"]["#bigint"]),
    }
print(json.dumps(traces, indent=2))
