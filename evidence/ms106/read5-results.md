# Five-hertz comparison results

This is a local synthetic profile, with raw data and methods in [read5-comparison.md](read5-comparison.md). The 10 Hz instrumented schedule miss remains unresolved. The five results share two incremental join engines and keep the same fixed orders control in every arm. The extra eight unrelated pairs also add one output group.

Each row is one repetition with three 96-transaction windows. Rate is the median of the three window throughputs. p99 is the largest window p99 for source commit to the first sampled completed correct snapshot batch, not a pooled p99 or earliest visibility. CPU and RSS cover the worker lifetime including setup and collection. Cold is resume-to-ready. Requests and body bytes are totals for the three steady phases, including reads and background maintenance. Peak storage is the arm lifetime and settled storage is the final sample.

## Ordinary runs

| Rep | Extra pairs | Results | Rate tx/s | Read p99 ms | Trace p99 ms | CPU s | Peak RSS MiB | Cold s | Cold requests / request B / response B | GET | LIST | PUT | Multi-delete | Request body B | Response body B | Peak objects / B | Settled objects / B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 1 | 4.994 | 303.0 | 127.3 | 2.51 | 19.83 | 0.176 | 89 / 5644 / 40042 | 3056 | 723 | 405 | 347 | 365667 | 3497184 | 48 / 41648 | 9 / 7154 |
| 0 | 0 | 2 | 4.992 | 298.6 | 125.8 | 2.65 | 20.03 | 0.166 | 89 / 5644 / 40133 | 3020 | 707 | 405 | 318 | 367405 | 3528964 | 40 / 34317 | 9 / 7246 |
| 0 | 0 | 5 | 4.994 | 282.3 | 113.9 | 2.72 | 19.88 | 0.183 | 89 / 5644 / 40539 | 3027 | 707 | 404 | 331 | 393009 | 3505890 | 40 / 36554 | 9 / 7646 |
| 0 | 8 | 1 | 4.992 | 294.8 | 105.2 | 2.64 | 19.95 | 0.177 | 89 / 5644 / 41992 | 2996 | 707 | 402 | 330 | 363961 | 3473795 | 40 / 34828 | 9 / 8134 |
| 0 | 8 | 2 | 4.992 | 305.3 | 139.6 | 2.69 | 19.97 | 0.170 | 89 / 5644 / 42153 | 3023 | 707 | 402 | 330 | 374057 | 3462668 | 40 / 35735 | 9 / 8296 |
| 0 | 8 | 5 | 4.992 | 314.2 | 140.5 | 2.75 | 19.86 | 0.164 | 89 / 5644 / 42809 | 3032 | 707 | 402 | 330 | 414505 | 3504394 | 40 / 39372 | 9 / 8946 |
| 1 | 0 | 1 | 4.992 | 301.2 | 109.1 | 2.68 | 20.11 | 0.174 | 89 / 5644 / 40042 | 3026 | 707 | 405 | 332 | 363447 | 3514332 | 41 / 34608 | 9 / 7154 |
| 1 | 0 | 2 | 4.991 | 293.7 | 117.0 | 2.78 | 19.77 | 0.179 | 89 / 5644 / 40133 | 2999 | 707 | 403 | 330 | 367163 | 3482807 | 40 / 34317 | 9 / 7246 |
| 1 | 0 | 5 | 4.992 | 312.0 | 133.4 | 2.76 | 19.89 | 0.202 | 89 / 5644 / 40539 | 3037 | 707 | 403 | 317 | 391033 | 3516394 | 40 / 36554 | 9 / 7646 |
| 1 | 8 | 1 | 4.992 | 300.9 | 123.0 | 2.70 | 19.88 | 0.203 | 89 / 5644 / 41992 | 3019 | 707 | 404 | 331 | 364969 | 3509993 | 41 / 35636 | 9 / 8134 |
| 1 | 8 | 2 | 4.992 | 294.5 | 115.1 | 2.78 | 19.98 | 0.185 | 89 / 5644 / 42153 | 3023 | 707 | 402 | 318 | 372865 | 3496065 | 40 / 35735 | 9 / 8296 |
| 1 | 8 | 5 | 4.992 | 296.3 | 122.2 | 2.73 | 19.89 | 0.169 | 89 / 5644 / 42809 | 3011 | 707 | 402 | 330 | 414529 | 3484462 | 40 / 39372 | 9 / 8946 |
| 2 | 0 | 1 | 4.992 | 304.4 | 115.7 | 2.74 | 19.77 | 0.201 | 89 / 5644 / 40042 | 3028 | 707 | 403 | 331 | 362343 | 3510320 | 40 / 33802 | 9 / 7154 |
| 2 | 0 | 2 | 4.992 | 292.9 | 126.8 | 2.72 | 19.77 | 0.174 | 89 / 5644 / 40133 | 3027 | 707 | 404 | 331 | 368169 | 3515704 | 41 / 35142 | 9 / 7246 |
| 2 | 0 | 5 | 4.992 | 303.0 | 125.2 | 2.71 | 19.75 | 0.189 | 89 / 5644 / 40539 | 3040 | 707 | 405 | 319 | 393337 | 3483713 | 39 / 35643 | 9 / 7646 |
| 2 | 8 | 1 | 4.992 | 287.7 | 111.7 | 2.67 | 19.84 | 0.169 | 89 / 5644 / 41992 | 3005 | 707 | 402 | 330 | 363961 | 3464230 | 41 / 35636 | 9 / 8134 |
| 2 | 8 | 2 | 4.991 | 292.1 | 142.0 | 2.71 | 19.83 | 0.174 | 89 / 5644 / 42153 | 3017 | 707 | 404 | 319 | 373645 | 3485934 | 40 / 35735 | 9 / 8296 |
| 2 | 8 | 5 | 4.994 | 288.6 | 123.9 | 2.77 | 20.00 | 0.225 | 89 / 5644 / 42809 | 3027 | 707 | 402 | 318 | 413313 | 3501627 | 40 / 39372 | 9 / 8946 |

Across the 54 steady windows, HTTP statuses by method were GET 200 = 5,806, GET 206 = 1,080, GET 304 = 23,611, GET 404 = 23,916, HEAD 200 = 4, LIST 200 = 12,742, MULTI_DELETE 200 = 5,892, PUT 200 = 7,255, PUT 412 = 4.
Object-path classes over the same windows were compaction_metadata = 10,377, manifest = 18,599, other/mixed = 27,111, shared = 12,742, sst = 1,855, wal = 9,626.

## Instrumented runs

| Rep | Extra pairs | Results | Rate tx/s | Read p99 ms | Trace p99 ms | CPU s | Peak RSS MiB | Cold s | Cold requests / request B / response B | GET | LIST | PUT | Multi-delete | Request body B | Response body B | Peak objects / B | Settled objects / B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 1 | 4.992 | 295.7 | 108.1 | 2.78 | 19.77 | 0.169 | 89 / 5644 / 40042 | 3024 | 707 | 402 | 330 | 361643 | 3524516 | 41 / 34608 | 9 / 7154 |
| 0 | 0 | 2 | 4.993 | 313.8 | 133.1 | 2.78 | 19.89 | 0.178 | 89 / 5644 / 40133 | 3014 | 707 | 403 | 331 | 367973 | 3477437 | 40 / 34317 | 9 / 7246 |
| 0 | 0 | 5 | 4.992 | 301.7 | 123.6 | 2.82 | 19.84 | 0.172 | 89 / 5644 / 40539 | 3027 | 707 | 406 | 332 | 393993 | 3534374 | 40 / 36554 | 9 / 7646 |
| 0 | 8 | 1 | 4.994 | 287.6 | 117.7 | 2.79 | 19.83 | 0.198 | 89 / 5644 / 41992 | 3012 | 707 | 402 | 318 | 362599 | 3481515 | 40 / 35475 | 9 / 8134 |
| 0 | 8 | 2 | 4.992 | 301.3 | 127.9 | 2.40 | 19.89 | 0.204 | 89 / 5644 / 42153 | 3076 | 723 | 404 | 345 | 376632 | 3561882 | 47 / 43582 | 9 / 8296 |
| 0 | 8 | 5 | 4.994 | 337.5 | 135.1 | 2.55 | 19.83 | 0.176 | 89 / 5644 / 42809 | 3045 | 715 | 404 | 334 | 416723 | 3489927 | 40 / 39372 | 9 / 8946 |
| 1 | 0 | 1 | 4.992 | 293.7 | 110.5 | 2.20 | 19.83 | 0.178 | 89 / 5644 / 40042 | 3046 | 715 | 403 | 320 | 361489 | 3544448 | 47 / 40833 | 9 / 7154 |
| 1 | 0 | 2 | 4.991 | 301.3 | 123.0 | 2.40 | 19.92 | 0.177 | 89 / 5644 / 40133 | 3031 | 715 | 402 | 344 | 369809 | 3481164 | 40 / 34317 | 9 / 7246 |
| 1 | 0 | 5 | 4.993 | 311.3 | 114.7 | 2.49 | 19.81 | 0.193 | 89 / 5644 / 40539 | 3083 | 715 | 407 | 347 | 397302 | 3544217 | 40 / 36835 | 9 / 7646 |
| 1 | 8 | 1 | 4.991 | 296.5 | 122.1 | 2.74 | 19.88 | 0.184 | 89 / 5644 / 41992 | 3021 | 707 | 402 | 317 | 362957 | 3484068 | 40 / 34828 | 9 / 8134 |
| 1 | 8 | 2 | 4.992 | 296.0 | 116.6 | 2.72 | 19.83 | 0.196 | 89 / 5644 / 42153 | 2992 | 707 | 402 | 330 | 374081 | 3481139 | 40 / 35735 | 9 / 8296 |
| 1 | 8 | 5 | 4.994 | 297.2 | 131.4 | 2.71 | 19.88 | 0.172 | 89 / 5644 / 42809 | 3048 | 707 | 405 | 319 | 415025 | 3506091 | 40 / 39372 | 9 / 8946 |
| 2 | 0 | 1 | 4.992 | 303.3 | 136.6 | 2.69 | 19.89 | 0.188 | 89 / 5644 / 40042 | 3017 | 707 | 404 | 331 | 363449 | 3494051 | 40 / 33802 | 9 / 7154 |
| 2 | 0 | 2 | 4.992 | 282.5 | 131.2 | 2.68 | 20.09 | 0.195 | 89 / 5644 / 40133 | 3018 | 707 | 403 | 317 | 366455 | 3511724 | 40 / 34317 | 9 / 7246 |
| 2 | 0 | 5 | 4.992 | 309.7 | 129.1 | 2.68 | 19.80 | 0.178 | 89 / 5644 / 40539 | 3000 | 707 | 401 | 317 | 389836 | 3453485 | 40 / 36554 | 9 / 7646 |
| 2 | 8 | 1 | 4.992 | 303.0 | 119.2 | 2.74 | 19.98 | 0.155 | 89 / 5644 / 41992 | 3009 | 707 | 403 | 331 | 364797 | 3501709 | 40 / 34828 | 9 / 8134 |
| 2 | 8 | 2 | 4.991 | 305.3 | 115.2 | 2.73 | 20.03 | 0.181 | 89 / 5644 / 42153 | 3014 | 707 | 403 | 319 | 373765 | 3497960 | 40 / 36210 | 9 / 8296 |
| 2 | 8 | 5 | 4.992 | 305.6 | 135.9 | 2.71 | 19.94 | 0.177 | 89 / 5644 / 42809 | 3051 | 707 | 405 | 319 | 415345 | 3506484 | 40 / 39372 | 9 / 8946 |

Across the 54 steady windows, HTTP statuses by method were GET 200 = 5,842, GET 206 = 1,080, GET 304 = 23,659, GET 404 = 23,947, HEAD 200 = 6, LIST 200 = 12,774, MULTI_DELETE 200 = 5,901, PUT 200 = 7,255, PUT 412 = 6.
Object-path classes over the same windows were compaction_metadata = 10,396, manifest = 18,660, other/mixed = 27,154, shared = 12,774, sst = 1,858, wal = 9,628.

## Scope and interpretation

HTTP body bytes exclude headers, physical TCP retransmission and incomplete transfers. The non-2xx aggregate includes ordinary 304 and 404 responses, so it is not an operation-failure rate. Lists and mixed deletions are shared or unclassified. Path categories do not identify the internal task. Background work can cross phase boundaries. Raw files retain per-arm operation, status and class counts, administration and recovery phases, clock samples and every source/event/response mapping.

Trace p99 is the largest window p99 from transaction start to receipt of the post-durability and feedback event. It includes transaction execution, event queue and scheduling and is separate from sampled read latency.

Across the instrumented final 96-change windows, source-map accesses were 768 and the shared unfiltered join reported 1,728 probes and 1,152 visits in every arm. Each enabled result map recorded 192 accesses. Five-result arms additionally reported 1,280 filtered-join probes and 768 visits. For 1/2/5 results, head-serialization visits were 0/192/768 with no extra pairs and 0/288/1,152 with eight pairs. The added pairs also create an output group, so this is not a pure unrelated-state locality test.

All instrumented compaction spools reported complete. Their decoded whole-arm transitions had no running-to-scheduled releases, repeated claims or terminal failures. Callback time and captured bytes are retained per arm in the raw records. This observes those compaction transitions, not every possible internal request retry or independent maintenance action.

Recovery results and the first distinguishing update were independently compared with PostgreSQL. The runner measured cold time to ready and cold object traffic. It did not separately time the first update. Resource and latency values reflect this host and workload, including trace and, for the instrumented matrix, synchronous spool overhead. They do not establish provider cost, beyond-RAM behavior, cross-host fencing, hundreds of views or production readiness.
