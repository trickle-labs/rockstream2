"""Repeat the existing 5 Hz overlap workload and time its first cold update."""
import argparse
import hashlib
import json
import platform
import signal
import subprocess
from pathlib import Path

from benchmark_native_overlap import checks, run_arm, silo


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    signal.signal(signal.SIGALRM, checks.timeout)
    print(json.dumps({
        'binary': str(binary), 'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
        'platform': platform.platform(), 'python': platform.python_version(),
        'postgresql': subprocess.check_output(['pg_config', '--version'], text=True).strip(),
        'fixture': '3 repetitions, 0/8 unrelated pairs, 1/2/5 results; 3 windows of 96 at 5/s',
        'scope': 'First post-cold transaction through feedback and completed PostgreSQL-oracle '
                 'verification of every enabled result and orders. Includes source/driver/oracle '
                 'overhead; not earliest visibility. All results were read once after resume before '
                 'this transaction, so the read path is not strictly unwarmed. '
                 'PostgreSQL commit time is microsecond precision; '
                 'clock samples bound observed offsets, not unobserved step-and-reversal.',
    }), flush=True)
    with silo() as store:
        for repetition in range(3):
            for unrelated in (0, 8):
                for count in (1, 2, 5):
                    print(json.dumps(run_arm(binary, store, count, repetition, unrelated,
                                             snapshot_rate=5)), flush=True)


if __name__ == '__main__':
    main()
