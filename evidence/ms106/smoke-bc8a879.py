"""One five-result arm of the existing MS-106 cold-update workload."""
import hashlib
import json
import platform
import signal
import subprocess
import sys
import time
from pathlib import Path

root = Path(sys.argv[1]).resolve(strict=True)
binary = Path(sys.argv[2]).resolve(strict=True)
sys.path.insert(0, str(root / "scripts"))
from benchmark_native_overlap import checks, run_arm, silo

signal.signal(signal.SIGALRM, checks.timeout)
start = time.monotonic()
print(json.dumps({
    "binary": str(binary),
    "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
    "source_commit": subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip(),
    "source_tree": subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD^{tree}"], text=True).strip(),
    "runner_sha256": hashlib.sha256((root / "scripts" / "benchmark_native_overlap.py").read_bytes()).hexdigest(),
    "wrapper_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
    "postgresql": subprocess.check_output(["pg_config", "--version"], text=True).strip(),
    "platform": platform.platform(),
    "python": platform.python_version(),
    "scope": "One five-result arm, zero unrelated pairs, three windows at 5/s and five snapshots/s. "
             "First cold update includes feedback and independent PostgreSQL oracle checks after "
             "an earlier recovered-state read; it is not an untouched-cache latency measurement."
}), flush=True)
with silo() as store:
    result = run_arm(binary, store, 5, 0, 0, snapshot_rate=5)
print(json.dumps({"elapsed_seconds": time.monotonic() - start, "arm": result}), flush=True)
