"""Measure the 12 previously unattempted retry-notification configurations once."""
import argparse
import hashlib
import json
import os
import signal
import traceback
from pathlib import Path

from benchmark_native_overlap import checks, run_arm, silo

PRIOR_SHA = "ec71158947eda5cce283ec6875cb4fdb339d513abe729a43d3c1ea34b70ba6c8"
FAILURE_SHA = "bd660d4f20455386d7680fa0feef4b1cc51eeb8ae99747642f007179f85ba9cd"
BINARY_SHA = "1bc40cd1961a59410729b66d867446e70a5f06f4f8cac47ac46e9b28286dc418"
RUNNER_SHA = "dc4df1fa4a47bcb157c45d448c430bb1039dd61af63f3bee299a22028f63587a"
PROXY_SHA = "4bfda490c5ce333cfda462dce1a9bd53020def4aab6d6c28a8613b0a3e16b617"
COMPLETED = [(0, 0, 1), (0, 0, 2), (0, 0, 5), (0, 8, 1), (0, 8, 2)]
FAILED = (0, 8, 5)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def remaining(records):
    observed = [(row["repetition"], row["unrelated_pairs"], row["results"]) for row in records]
    if observed != COMPLETED:
        raise ValueError("prior completed-arm sequence mismatch")
    matrix = [(rep, extra, count) for rep in range(3) for extra in (0, 8) for count in (1, 2, 5)]
    return [arm for arm in matrix if arm not in COMPLETED and arm != FAILED]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--prior", type=Path, required=True)
    parser.add_argument("--failure", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    runner = Path(__file__).with_name("benchmark_native_overlap.py")
    proxy = Path(__file__).with_name("native_silo.py")
    if (os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") != "confirmed"
            or digest(binary) != BINARY_SHA or digest(args.prior) != PRIOR_SHA
            or digest(args.failure) != FAILURE_SHA or digest(runner) != RUNNER_SHA
            or digest(proxy) != PROXY_SHA):
        raise ValueError("retry profile identity or opt-in mismatch")
    data = [json.loads(line) for line in args.prior.read_text().splitlines()]
    if data[0].get("binary_sha256") != BINARY_SHA or not data[0].get("retry_notifications_enabled"):
        raise ValueError("prior header mismatch")
    arms = remaining(data[1:])
    if len(arms) != 12:
        raise AssertionError("remaining-arm count")
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "manifest.json").write_text(json.dumps({
        "binary_sha256": BINARY_SHA, "runner_sha256": RUNNER_SHA, "proxy_sha256": PROXY_SHA,
        "prior_sha256": PRIOR_SHA, "failure_sha256": FAILURE_SHA,
        "completed": COMPLETED, "failed_excluded": FAILED, "unattempted": arms,
        "scope": "Each previously unattempted arm once; original failure remains unresolved. "
                 "Scheduled notifications are sampled, not complete retry attribution."
    }, indent=2) + "\n")
    signal.signal(signal.SIGALRM, checks.timeout)
    failures = 0
    with silo() as store:
        for rep, extra, count in arms:
            label = f"rep-{rep}-unrelated-{extra}-results-{count}"
            try:
                result = run_arm(binary, store, count, rep, extra, snapshot_rate=5)
                (args.output / f"{label}.json").write_text(json.dumps(result) + "\n")
                print(f"{label}: passed", flush=True)
            except Exception:  # noqa: BLE001 - preserve each independent failure and continue
                failures += 1
                (args.output / f"{label}.stderr").write_text(traceback.format_exc())
                print(f"{label}: failed", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
