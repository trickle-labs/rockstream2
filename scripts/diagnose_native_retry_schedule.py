"""At most three diagnostic trials for the failed opt-in 5 Hz fixture."""
import argparse
import hashlib
import json
import os
import signal
import traceback
from pathlib import Path

import benchmark_native_overlap as benchmark

BINARY_SHA = "1bc40cd1961a59410729b66d867446e70a5f06f4f8cac47ac46e9b28286dc418"
FAILURE_SHA = "bd660d4f20455386d7680fa0feef4b1cc51eeb8ae99747642f007179f85ba9cd"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--failure", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    if (digest(binary) != BINARY_SHA or digest(args.failure) != FAILURE_SHA
            or os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") != "confirmed"):
        raise ValueError("diagnostic identity mismatch")
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "manifest.json").write_text(json.dumps({
        "binary_sha256": BINARY_SHA, "failure_sha256": FAILURE_SHA,
        "runner_sha256": digest(Path(benchmark.__file__)),
        "proxy_sha256": digest(Path(benchmark.__file__).with_name("native_silo.py")),
        "fixture": "rep0, 8 extra pairs, 5 results, three 96-transaction windows, 5 Hz read/source",
        "maximum_trials": 3,
        "scope": "diagnostic only; 100 ms start gate unchanged; timing instrumentation perturbs workload; "
                 "stop on first failure, passes inconclusive and do not replace the original failed arm"
    }, indent=2) + "\n")
    signal.signal(signal.SIGALRM, benchmark.checks.timeout)
    for index in range(3):
        try:
            with benchmark.silo() as store:
                result = benchmark.run_arm(binary, store, 5, 0, 8, snapshot_rate=5)
            (args.output / f"trial-{index}.json").write_text(json.dumps(result) + "\n")
            print(f"trial {index}: passed", flush=True)
        except Exception:  # noqa: BLE001 - retain and stop on first diagnostic failure
            (args.output / f"trial-{index}.stderr").write_text(traceback.format_exc())
            print(f"trial {index}: failed", flush=True)
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
