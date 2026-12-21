"""Verify local archive integrity and reproduce the recorded diagnostic outcomes."""
import gzip
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
CASES = {"repeat": 2, "cycles": 2, "pressure67": 0, "pressure68": 0, "exhaust68": 0}


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def index(file, names):
    lines = (ROOT / file).read_text(encoding="ascii").splitlines()
    entries = dict(line.split("  ", 1)[::-1] for line in lines)
    require(len(lines) == len(names) and set(entries) == names, file)
    return entries


def verify():
    files = {"README.md", "verify.py", "raw.sha256", "repeat.py", "cycles.py", "pressure.py", "exhaust68.py"}
    files.update(case + suffix for case in CASES for suffix in (".events.jsonl", ".records.jsonl.gz", ".result.json"))
    for name, expected in index("SHA256SUMS", files).items():
        require(hashlib.sha256((ROOT / name).read_bytes()).hexdigest() == expected, name)
    raw = index("raw.sha256", {case + ".records.jsonl" for case in CASES})
    for case, expected_code in CASES.items():
        name = case + ".records.jsonl"
        with gzip.open(ROOT / (name + ".gz"), "rb") as stream:
            data = stream.read((48 << 20) + 1)
        require(len(data) <= 48 << 20 and hashlib.sha256(data).hexdigest() == raw[name], name)
        events = [json.loads(line) for line in (ROOT / (case + ".events.jsonl")).read_bytes().splitlines()]
        require([row[1] for row in events] == ["idle"] * 4 + [
            "creating", "created", "inspect", "start", "exit", "inspect", "removed"
        ], case + " lifecycle")
        require(events[5][2] == events[6][2] == events[9][2] == events[10][2]
                and events[6][4] == events[9][4] == "none" and events[8][2] == 0
                and events[9][-3:] == ["exited", False, 0], case + " cleanup")
        script = "pressure" if case.startswith("pressure") else case
        replay = subprocess.run([sys.executable, "-IB", str(ROOT / (script + ".py")), "/dev/stdin"],
                                input=data, stdout=subprocess.PIPE, timeout=30)
        require(replay.returncode == expected_code, case + " replay status")
        require(replay.stdout == (ROOT / (case + ".result.json")).read_bytes(), case + " result")
        meaning = "growth check failed" if expected_code == 2 else "pressure check passed"
        print(f"{case} reproduced exit {expected_code} ({meaning})")


if __name__ == "__main__":
    verify()
