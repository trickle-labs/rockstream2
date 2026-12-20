"""Run a fresh, complete 1/2/5 retry-notification matrix with the fixed 5 Hz gate."""
import argparse
import hashlib
import json
import os
import platform
import signal
import subprocess
import sys
import traceback
from pathlib import Path

from benchmark_native_overlap import checks, run_arm, silo


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--expect-binary-sha256", required=True)
    parser.add_argument("--expect-runner-sha256", required=True)
    parser.add_argument("--expect-proxy-sha256", required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    runner = Path(__file__).with_name("benchmark_native_overlap.py")
    proxy = Path(__file__).with_name("native_silo.py")
    if os.environ.get("ROCKSTREAM_NATIVE_RETRY_NOTIFICATIONS") != "confirmed":
        raise ValueError("retry-notification opt-in is required")
    hashes = (digest(binary), digest(runner), digest(proxy))
    if hashes != (args.expect_binary_sha256, args.expect_runner_sha256, args.expect_proxy_sha256):
        raise ValueError("profile input hash mismatch")
    repository = Path(__file__).resolve().parents[1]
    commit = subprocess.run(["git", "-C", str(repository), "rev-parse", "HEAD"],
                            capture_output=True, text=True, timeout=5, check=True).stdout.strip()
    if subprocess.run(["git", "-C", str(repository), "status", "--porcelain"],
                      capture_output=True, text=True, timeout=5, check=True).stdout.strip():
        raise ValueError("profile source checkout must be clean")
    postgres_version = subprocess.run(["psql", "--version"], capture_output=True,
                                      text=True, timeout=5, check=True).stdout.strip()
    docker_version = subprocess.run(["docker", "info", "--format", "{{.ServerVersion}}"],
                                    capture_output=True, text=True, timeout=10, check=True).stdout.strip()
    args.output.mkdir(parents=True, exist_ok=False)
    arms = [(rep, extra, count) for rep in range(3) for extra in (0, 8) for count in (1, 2, 5)]
    manifest = {
        "binary_sha256": hashes[0],
        "runner_sha256": hashes[1],
        "proxy_sha256": hashes[2],
        "source_commit": commit,
        "platform": platform.platform(),
        "python": sys.version,
        "postgres_client": postgres_version,
        "docker_server": docker_version,
        "arms": arms,
        "schedule_hz": 5,
        "windows_per_arm": 3,
        "transactions_per_window": 96,
        "snapshot_start_lateness_guard_ms": 100,
        "historical_failures_preserved": [
            "Earlier 10 Hz instrumented schedule miss; cause unknown.",
            "Prior 5 Hz retry-notification rep0/eight-extra/five-result arm missed the read-start guard; no counter sample.",
        ],
        "counter_scope": "Sampled scheduled SlateDB retry notifications at recorded boundaries; zero is not proof that no retries occurred.",
        "status": "running",
        "completed": [],
    }

    def save():
        (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    save()
    signal.signal(signal.SIGALRM, checks.timeout)
    try:
        with silo() as store:
            for rep, extra, count in arms:
                label = f"rep-{rep}-unrelated-{extra}-results-{count}"
                try:
                    result = run_arm(binary, store, count, rep, extra, snapshot_rate=5)
                    (args.output / f"{label}.json").write_text(json.dumps(result) + "\n")
                    manifest["completed"].append({"arm": [rep, extra, count], "status": "passed"})
                    save()
                    print(f"{label}: passed", flush=True)
                except Exception:  # noqa: BLE001 - preserve the original diagnostic and do not retry to green
                    error = traceback.format_exc()
                    (args.output / f"{label}.stderr").write_text(error)
                    manifest["completed"].append({"arm": [rep, extra, count], "status": "failed"})
                    manifest["status"] = "stopped_on_failure"
                    save()
                    print(f"{label}: failed; retained diagnostic and stopped", flush=True)
                    return 1
    except KeyboardInterrupt:
        manifest["status"] = "interrupted"
        manifest["interruption"] = "KeyboardInterrupt; profile incomplete and retained records remain valid only as observations"
        save()
        return 130
    except Exception:  # noqa: BLE001 - persist any setup or teardown failure before returning
        manifest["status"] = "profile_setup_or_teardown_failed"
        (args.output / "profile.stderr").write_text(traceback.format_exc())
        save()
        return 1
    manifest["status"] = "all_18_arms_passed"
    save()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
