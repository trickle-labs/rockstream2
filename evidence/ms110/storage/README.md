# MS-110 isolated Silo diagnostics

**The strict storage growth check failed twice.** In both runs, settled inventory rose from 8 objects and 3,479 bytes at step 5 to 9 objects and 4,264 bytes at step 9. The extra sorted run contributed 345 bytes, the current and superseded manifests grew by 216 bytes each, and the latest job grew by 8 bytes. All four denied deletions at step 6 succeeded at step 7 in each run.

On the longer run, steps 13 and 17 each ended with 9 objects and 4,155 bytes. Each retained 3 selected SSTs totaling 1,691 bytes and a 914-byte superseded manifest. The two equal totals cover one matched comparison. Boundary values changed from 62 to 83 and 46 to 64 within the same decimal width. Later digit changes, different schedules and longer histories remain untested.

**Both initial pressure checks passed.** Each run started at 71 physical objects before copying one 997-byte selected SST to 185 unreachable keys. The fixture reached 256 objects. All 185 padding deletes failed at the proxy, all remained through drain, and all succeeded during the next ordinary open (`stock`). That open ended with 18 objects and 10,879 bytes in each run. Final inventories after another input and inspection were 29 objects and 20,694 bytes for 67 files and 30 objects and 21,776 bytes for 68. Both ended with six L0s and one sorted run.

**The separate 68-file exhaustion case passed.** It repeated the pressure setup and recovery, then exhausted the work request budget with concurrent compaction and 878 successful diagnostic HEADs on manifest 37. The exhausted worker reported 1,084 attempts against 1,083 proxy requests. One attempt failed before dispatch. Work calls reached zero with 982 control calls left. No further request from that worker reached the proxy after the recorded denial. Close failed and the worker exited 1 without publishing a result. After the proxy drained, a fresh worker recovered cut 70. The final 21 objects and 13,340 bytes included 5 selected SSTs and 5 additional SSTs protected by one checkpoint. This run did not wait for checkpoint expiry.

## Offline reproduction

From this directory on macOS or Linux, run `python3 -IB verify.py` with Python 3.11 or later. The command checks the file index, bounded decompression, exact raw hashes, recorded container lifecycle, checker exits and byte-for-byte result JSON. Exit zero from the wrapper means all five recorded outcomes were reproduced, including the two growth failures. It needs only the Python standard library and reads the included records through standard input. It does not launch workers or repeat the physical experiments.

`SHA256SUMS` indexes the supplied files except itself in lexical order. `raw.sha256` indexes the uncompressed record streams. Both use lowercase SHA-256, two spaces, a relative filename and LF. Gzip uses level 9, an empty filename and zero mtime. Events and results are unmodified. The traces retain their original JSON lines including 237 binary manifest and 172 binary compactions captures encoded in base64, plus their recorded SlateDB decoder output. The checkers use that output and compare captures with PUT digests. They do not run a second binary decoder.

| Case | Instrumented source base | Worker processes | Launcher exit | Offline checker exit |
| --- | --- | ---: | ---: | ---: |
| repeat | `a6ac0aa61200ad75992692f8f4046ec2434f4bd9` | 9 | 0 | 2 |
| cycles | `5d33fb63db791f9f758be35c73bdd69fa9dd2bd7` | 17 | 0 | 2 |
| pressure67 | `5d33fb63db791f9f758be35c73bdd69fa9dd2bd7` | 8 | 0 | 0 |
| pressure68 | `5d33fb63db791f9f758be35c73bdd69fa9dd2bd7` | 9 | 0 | 0 |
| exhaust68 | `380b8d65e40f1319bffe8ca5b68d4fa239733709` | 11 | 0 | 0 |

Image identities are in each launcher event stream. Each record stream includes worker, decoder, Silo and driver hashes in `scope.pins`. The repeat and cycles checkers are the original offline scripts. To remove the build-tree dependency, `pressure.py` and `exhaust68.py` inline `FROZEN`, `wal`, `expected` and a function-local copy of the fixture assertion from the recorded driver in place of the original import and search path setup. The original pressure checker hash is `c4332c00a4ea6a7798eb2f22ccda8a7abe6f2883d41a3f70e2521a991e7bff23`. The original exhaustion checker hash is `59bc22a4ba607b26f763a0d6a55ddc78c69780874fe8632147981d352eb2ed90`. Their result rows give step, writer epoch, replay-after WAL ID, last L0 sequence, live count, live bytes, requests, PUT attempts, attempted bytes, confirmed PUTs and confirmed bytes.

## Resource accounting

Paired values give observed usage and ceiling. Request totals include attempts. PUT bytes are attempted payload bytes. Direct controls include bucket creation and final and handoff inventories. Each pressure case also includes 185 direct copies totaling 184,445 bytes under the 190-copy and 2 MiB limits. Health probes are separate.

| Case | Proxy requests | PUTs | PUT bytes (8 MiB cap) | WAL PUTs | Compactions metadata PUTs | Direct controls | Health probes |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| repeat | 1,116 / 2,048 | 118 / 224 | 51,662 | 19 / 32 | 14, 15 (each < 32) | 19 / 19 | 4 |
| cycles | 2,368 / 4,096 | 242 / 384 | 124,598 | 35 / 35 | 14, 13, 18, 20 (each < 32) | 35 / 35 | 5 |
| pressure67 | 2,248 / 8,192 | 152 / 224 | 74,679 | 80 / 81 | 22 / 40 | 204 / 224 | 5 |
| pressure68 | 2,510 / 8,192 | 157 / 224 | 77,300 | 81 / 81 | 24 / 40 | 206 / 224 | 4 |
| exhaust68 | 3,712 / 8,192 | 185 / 224 | 97,796 | 85 / 85 | 32 / 48 | 210 / 224 | 4 |

| Case | Peak live objects | Peak payload bytes | Peak upstream in flight | Peak cgroup bytes | Longest worker (s) | Driver trace span / timeout (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| repeat | 31 | 18,222 | 7 | 323,186,688 | 1.485 | 20.764 / 49 |
| cycles | 39 | 25,725 | 8 | 364,408,832 | 1.747 | 43.094 / 70 |
| pressure67 | 282 | 227,836 | 20 | 257,470,464 | 7.819 | 12.873 / 49 |
| pressure68 | 287 | 230,457 | 19 | 268,988,416 | 7.278 | 13.077 / 49 |
| exhaust68 | 287 | 230,457 | 18 | 282,755,072 | 7.334 | 15.378 / 49 |

Peaks count confirmed object payloads, excluding provider overhead. The pressure fill counter alone misses direct copies. The padded LIST shows 256 objects and 213,566 bytes, with the overall peak reached later at stock. Pressure limits were 512 objects and 16 MiB. Worker time was capped at 20 seconds, proxy concurrency at 32 handlers and the driver log at 20 MiB. Each isolated container had two CPUs, 160 PIDs, 512 MiB memory, zero swap and a 384 MiB measured peak cutoff. No memory or PID limit event was recorded. Driver span runs from the start event through completion. Times describe these traces only.

## Coverage limits

The instrumented worker replaced PostgreSQL input with a synthetic fixture. Pressure setup flushed through cut 5, skipped routine every-16 input flushing and appended 64 ordinary WALs. The first replacement died after the owner marker. The second died after its fence (67) or owner marker (68). Ordinary reopen refused before mutation. Both 68-file runs interrupted maintenance after replay and before writing the owner. Maintenance left the WAL unchanged. All three ordinary pressure reopens recovered cut 69 with the frozen orders result from cut 1, failure at 2 and active sales of −4,000 cents. Cut 70 then joined two orders for 3,800 cents and survived inspection.

Killed workers and the pre-mutation refusals have proxy accounting only. The exhausted worker also reported its internal charges. These runs cover neither unlimited interruption nor general cleanup convergence, PostgreSQL feedback, production qualification or later revisions. The bundle retains fixture-only metadata, local loopback observations, ephemeral process and container identifiers, and request digests. It excludes live launchers, credentials, auth headers, raw WAL and SST bodies, host build logs, binaries and service configuration.
