"""Localize a missed snapshot schedule with at most three capture-free trials."""
import argparse
import hashlib
import json
import signal
import traceback
from pathlib import Path

import benchmark_native_overlap as benchmark

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--binary", type=Path, required=True)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
binary = args.binary.resolve(strict=True)
output = args.output.resolve()
output.mkdir(parents=True, exist_ok=False)
signal.signal(signal.SIGALRM, benchmark.checks.timeout)
manifest = {"binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "fixture": "results=2, unrelated_pairs=0, repetition=1; 3x96 at 5/s; 10 snapshots/s",
            "limit": "at most three capture-free trials; stop on first error; 100 ms gate unchanged",
            "overhead": "per-command monotonic clock sampling; ps CPU/state sampled only after error"}
(output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
for trial in range(3):
    try:
        with benchmark.silo() as store:
            result = benchmark.run_arm(binary, store, 2, 1, 0)
        (output / f"trial-{trial}.json").write_text(json.dumps(result, indent=2) + "\n")
    except Exception:  # noqa: BLE001 - preserve the first failed trial and stop
        (output / f"trial-{trial}.stderr").write_text(traceback.format_exc())
        print(json.dumps({"trial": trial, "status": "failed"}), flush=True)
        raise SystemExit(1) from None
    print(json.dumps({"trial": trial, "status": "passed"}), flush=True)
