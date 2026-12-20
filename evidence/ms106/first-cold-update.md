# First verified update after replacement

This supplements, and does not replace, the [5 Hz comparison](read5-comparison.md). The [predeclared profile](https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7893046766) ran all 18 combinations with runner `2652066aa812a9bbd58e93aa75c983971b2239e5` and release binary SHA-256 `07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e`. It exited 0 and its stderr was empty. The JSONL header records the local macOS, Python 3.9.6 and PostgreSQL 18.7 environment. Its SHA-256 is `37ad8b2cfbfecf9c120fed8c3121746ab78c6b3133c2cf637388cd9da83f92d7`.

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -u scripts/benchmark_native_cold_update.py --binary /private/tmp/rs106-merged-release/release/rockstream > /private/tmp/ms106-first-cold-update.jsonl 2> /private/tmp/ms106-first-cold-update.stderr
```

An initial sandboxed attempt could not access the Docker socket and stopped before any arm. Its [header](first-cold-update-sandbox-denied.jsonl) and [error](first-cold-update-sandbox-denied.stderr) are preserved. The successful run used authorized host execution. The [raw run](first-cold-update.jsonl) retains every arm, source XID and cut, clock pairs and checks; [stderr](first-cold-update.stderr) is empty.

The restored results were read and independently verified before the timed transaction, so this is the first update after replacement with a previously read state, not a strictly unwarmed read path. Each timing ends after source feedback and independently checking every enabled result and orders against PostgreSQL. It includes driver, polling and SQL oracle work; it is not earliest visibility or pure engine update latency. PostgreSQL commit timestamps have microsecond resolution; the runner bounds observed clock offset variation to 10 ms and checks the source-start/feedback bracket, but cannot exclude an unsampled clock step and reversal.

| Repetition | Extra pairs | Results | Start to verified ms | Commit to verified ms | Start to feedback ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 1 | 81.200 | 67.146 | 32.478 |
| 0 | 0 | 2 | 110.740 | 94.902 | 35.057 |
| 0 | 0 | 5 | 152.591 | 138.427 | 34.677 |
| 0 | 8 | 1 | 82.734 | 68.290 | 33.039 |
| 0 | 8 | 2 | 104.213 | 88.426 | 34.603 |
| 0 | 8 | 5 | 156.100 | 141.775 | 34.394 |
| 1 | 0 | 1 | 81.888 | 67.230 | 33.458 |
| 1 | 0 | 2 | 101.021 | 86.447 | 33.792 |
| 1 | 0 | 5 | 154.358 | 138.720 | 34.317 |
| 1 | 8 | 1 | 81.177 | 67.031 | 32.696 |
| 1 | 8 | 2 | 103.793 | 89.287 | 33.916 |
| 1 | 8 | 5 | 162.827 | 148.750 | 37.367 |
| 2 | 0 | 1 | 80.244 | 65.708 | 32.881 |
| 2 | 0 | 2 | 106.190 | 91.455 | 33.777 |
| 2 | 0 | 5 | 164.052 | 146.779 | 38.807 |
| 2 | 8 | 1 | 90.324 | 73.297 | 36.107 |
| 2 | 8 | 2 | 107.582 | 93.207 | 34.214 |
| 2 | 8 | 5 | 156.300 | 139.954 | 36.519 |

To reconstruct the table from retained raw records, convert `first_cold_update.start_to_verified_ns` and `commit_to_verified_ns` to milliseconds, and subtract `start_clock[0]` from `feedback_clock[0]` for the last column. Each arm runs the original three 96-transaction windows, fixed five-read batches, SQL checks and 100 ms start-lateness gate. The extra-pairs fixture also adds an output group. The earlier 10 Hz miss remains unresolved, and these local synthetic samples do not establish production readiness.
