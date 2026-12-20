"""Capture untried configurations after an incomplete instrumented matrix."""
import argparse
import hashlib
import json
import signal
import traceback
from pathlib import Path

import benchmark_native_overlap as benchmark

MATRIX = [(repetition, unrelated, count) for repetition in range(3)
          for unrelated in (0, 8) for count in (1, 2, 5)]
PREVIOUS = set(MATRIX[:7])
FAILED = (1, 0, 2)


def remaining_arms(records, binary_hash):
    if not records or records[0].get("binary_sha256") != binary_hash:
        raise ValueError("prior binary identity mismatch")
    keys = [(row["repetition"], row["unrelated_pairs"], row["results"]) for row in records[1:]]
    if len(keys) != 7 or set(keys) != PREVIOUS:
        raise ValueError("prior completed arm set mismatch")
    for row in records[1:]:
        if (len(row["windows"]) != 3 or any(len(w["commit_to_observed_read_ns"]) != 96
                                            or not w["access"]["instrumented"] for w in row["windows"])
                or not row["compactions_capture"]["complete"] or row["transport_failures"]):
            raise ValueError("prior completed arm evidence incomplete")
    return [arm for arm in MATRIX if arm not in PREVIOUS and arm != FAILED]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--decoder", type=Path, required=True)
    parser.add_argument("--prior", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--decoder-source-commit", required=True)
    parser.add_argument("--decoder-build-command", required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    decoder = args.decoder.resolve(strict=True)
    prior = args.prior.resolve(strict=True)
    binary_hash = hashlib.sha256(binary.read_bytes()).hexdigest()
    records = [json.loads(line) for line in prior.read_text().splitlines()]
    arms = remaining_arms(records, binary_hash)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    manifest = {"binary_sha256": binary_hash, "decoder_sha256": hashlib.sha256(decoder.read_bytes()).hexdigest(),
                "prior_sha256": hashlib.sha256(prior.read_bytes()).hexdigest(),
                "previous_arms": sorted(PREVIOUS), "failed_arm_excluded": FAILED, "untried_arms": arms,
                "decoder_source_reported_unverified": args.decoder_source_commit,
                "decoder_build_reported_unverified": args.decoder_build_command,
                "scope": "partial diagnostic only; failed arm is not retried; incomplete original matrix remains"}
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    signal.signal(signal.SIGALRM, benchmark.checks.timeout)
    failures = 0
    with benchmark.silo() as store:
        for repetition, unrelated, count in arms:
            label = f"rep-{repetition}-unrelated-{unrelated}-results-{count}"
            try:
                row = benchmark.run_arm(binary, store, count, repetition, unrelated, decoder, output,
                                        args.decoder_source_commit, args.decoder_build_command)
                (output / (label + ".json")).write_text(json.dumps(row, indent=2) + "\n")
            except Exception:  # noqa: BLE001 - retain each failed arm and continue the remaining matrix
                failures += 1
                (output / (label + ".stderr")).write_text(traceback.format_exc())
            print(json.dumps({"arm": label, "failures_so_far": failures}), flush=True)
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
