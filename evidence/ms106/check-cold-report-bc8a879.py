"""Recompute the 18 reported first-cold-update rows from their JSONL."""
import json
import re
import sys
from pathlib import Path

root = Path(sys.argv[1])
records = [json.loads(line) for line in (root / "evidence/ms106/first-cold-update.jsonl").read_text().splitlines()]
rows = []
for arm in records[1:]:
    update = arm["first_cold_update"]
    feedback = update["feedback_clock"][0] - update["start_clock"][0]
    rows.append("| {} | {} | {} | {:.3f} | {:.3f} | {:.3f} |".format(
        arm["repetition"], arm["unrelated_pairs"], arm["results"],
        update["start_to_verified_ns"] / 1_000_000,
        update["commit_to_verified_ns"] / 1_000_000, feedback / 1_000_000,
    ))
report = (root / "evidence/ms106/first-cold-update.md").read_text()
reported = re.findall(r"^\| \d+ \| \d+ \| \d+ \| [0-9.]+ \| [0-9.]+ \| [0-9.]+ \|$", report, re.MULTILINE)
if len(records) != 19 or len(rows) != 18 or reported != rows:
    raise AssertionError("first-cold-update table does not match all 18 raw arms")
print("all 18 first-cold-update table rows match retained JSONL")
