"""Alternate capture off/on on the failed two-result fixture without changing its schedule."""
import argparse
import hashlib
import json
import signal
import traceback
from pathlib import Path

import benchmark_native_overlap as benchmark


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--binary", type=Path, required=True)
parser.add_argument("--decoder", type=Path, required=True)
parser.add_argument("--decoder-source-commit", required=True)
parser.add_argument("--decoder-build-command", required=True)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
binary = args.binary.resolve(strict=True)
decoder = args.decoder.resolve(strict=True)
output = args.output.resolve()
output.mkdir(parents=True, exist_ok=False)
signal.signal(signal.SIGALRM, benchmark.checks.timeout)
manifest = {"binary_sha256": digest(binary), "decoder_sha256": digest(decoder),
            "decoder_source_commit_reported": args.decoder_source_commit,
            "decoder_build_command_reported": args.decoder_build_command,
            "trials": [False, True, True, False, False, True],
            "fixture": "results=2, unrelated_pairs=0, repetition=1; 3x96 at 5/s; 10 snapshots/s",
            "scope": "diagnosis only; 100 ms schedule gate unchanged; callback totals do not prove overlap; "
                     "per-command monotonic clock reads add overhead; ps CPU/state is sampled only after failure "
                     "and does not establish host scheduling cause"}
(output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
failures = 0
for index, capture_on in enumerate(manifest["trials"]):
    label = f"trial-{index}-capture-{'on' if capture_on else 'off'}"
    try:
        with benchmark.silo() as store:
            result = benchmark.run_arm(binary, store, 2, 1, 0,
                                       decoder if capture_on else None,
                                       output / label if capture_on else None,
                                       args.decoder_source_commit if capture_on else None,
                                       args.decoder_build_command if capture_on else None)
        (output / (label + ".json")).write_text(json.dumps(result, indent=2) + "\n")
    except Exception:  # noqa: BLE001 - retain each independent trial and continue diagnosis
        failures += 1
        (output / (label + ".stderr")).write_text(traceback.format_exc())
    print(json.dumps({"trial": index, "capture": capture_on, "failures_so_far": failures}), flush=True)
if failures:
    raise SystemExit(1)
