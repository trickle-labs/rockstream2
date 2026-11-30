#!/usr/bin/env python3
"""Run a small Azure SlateDB restart test in separate, bounded processes."""
import argparse
import os
import subprocess
import sys
import uuid


def run(binary, timeout=120, execute=subprocess.run):
    run_id = str(uuid.uuid4())
    prefix = f"rockstream-g02-smoke-{run_id}"
    print(f"Test prefix: {prefix}", flush=True)
    for phase in ("write", "read", "cleanup"):
        try:
            result = execute([binary, phase, run_id], timeout=timeout, check=False)
        except (OSError, subprocess.TimeoutExpired):
            print(f"{phase}: inconclusive; inspect {prefix} before cleanup", file=sys.stderr)
            return 1
        if result.returncode != 0:
            print(f"{phase}: failed or inconclusive; inspect {prefix} before cleanup", file=sys.stderr)
            return 1
    print("SlateDB restart test passed and its prefix was cleaned up")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="built azure_recovery_smoke executable")
    args = parser.parse_args()
    if not (all(os.environ.get(k) for k in ("AZURE_STORAGE_ACCOUNT", "AZURE_STORAGE_CONTAINER"))
            and (os.environ.get("AZURE_STORAGE_ACCESS_KEY_FILE") or os.environ.get("AZURE_STORAGE_BEARER_TOKEN"))):
        print("Azure account, container and bearer token are required", file=sys.stderr)
        return 1
    return run(args.binary)


if __name__ == "__main__":
    sys.exit(main())
