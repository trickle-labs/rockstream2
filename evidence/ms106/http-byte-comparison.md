# Worker-to-proxy plaintext HTTP byte comparison

The [predeclared 5 Hz profile](https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7893977693) ran all 18 arms with exit 0 and empty stderr. The [raw JSONL](http-byte-comparison.jsonl) SHA-256 is `aad004657ce23d11ddb62b0fbb9e5bc382f6787646717c885ae88e8bd727dde5`. The runner was `1173c96f746e07e0bd8ca291cf925b0578565c85`, the binary SHA-256 `07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e`. Header metadata records the host, Python and PostgreSQL versions. The [live Silo control](http-byte-silo-control.stdout) exited 0; its SHA-256 is `edabba6470c610578cd76427c8c030219584987268f54396ea85c00f7c6b2e24` and its stderr is empty. It checks operation-count consistency, header presence and truncated upload flags; exact raw byte equality is independently checked by socketpair tests.

```sh
PYTHONDONTWRITEBYTECODE=1 python3 scripts/check-native-silo-metrics.py > /private/tmp/ms106-http-silo-control.stdout 2> /private/tmp/ms106-http-silo-control.stderr
PYTHONDONTWRITEBYTECODE=1 python3 -u scripts/benchmark_native_overlap.py --snapshot-rate 5 --binary /private/tmp/rs106-merged-release/release/rockstream > /private/tmp/ms106-http-comparison.jsonl 2> /private/tmp/ms106-http-comparison.stderr
```

Each row totals three steady windows of 96 changes. Columns give completed HTTP operations as `count / request bytes / response bytes`. These include plaintext request and status lines, headers and bodies at the worker–proxy boundary. Response bytes were accepted by the proxy stream, which does not prove worker receipt. They are not physical TCP or proxy-to-Silo bytes. The separate payload and status counters remain in the raw JSONL. Administrative and cold recovery phases, individual windows, handler-iteration counts at boundaries and incomplete counters are also retained there. Idle keep-alive iterations are included in the boundary counts, and work can cross a phase boundary.

| Rep | Extra pairs | Results | GET | LIST | PUT | MULTI_DELETE | HEAD | Cold request / response B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 1 | 3028 / 1751228 / 2491714 | 715 / 369753 / 2854379 | 403 / 576512 / 196664 | 333 / 285073 / 234790 | 0 / 0 / 0 | 57572 / 87358 |
| 0 | 0 | 2 | 3007 / 1739082 / 2471892 | 707 / 365412 / 2845874 | 403 / 582644 / 196664 | 332 / 284224 / 234092 | 0 / 0 / 0 | 57572 / 87449 |
| 0 | 0 | 5 | 3026 / 1750238 / 2487796 | 707 / 365412 / 2826352 | 400 / 604543 / 195200 | 317 / 271393 / 223526 | 0 / 0 / 0 | 57572 / 87861 |
| 0 | 8 | 1 | 3019 / 1746019 / 2489808 | 707 / 365412 / 2857080 | 405 / 581653 / 198332 | 318 / 272256 / 224238 | 1 / 557 / 624 | 57572 / 89308 |
| 0 | 8 | 2 | 3028 / 1751386 / 2496041 | 707 / 365412 / 2861715 | 403 / 589546 / 197356 | 330 / 282492 / 232662 | 1 / 557 / 624 | 57572 / 89469 |
| 0 | 8 | 5 | 3025 / 1749800 / 2486487 | 707 / 365412 / 2833712 | 401 / 627747 / 195688 | 318 / 272262 / 224244 | 0 / 0 / 0 | 57572 / 90131 |
| 1 | 0 | 1 | 3021 / 1747429 / 2481603 | 707 / 365412 / 2830355 | 404 / 578226 / 197844 | 318 / 272262 / 224244 | 1 / 557 / 624 | 57572 / 87358 |
| 1 | 0 | 2 | 3029 / 1751971 / 2487175 | 707 / 365412 / 2864772 | 401 / 580031 / 195688 | 330 / 282492 / 232662 | 0 / 0 / 0 | 57572 / 87449 |
| 1 | 0 | 5 | 3030 / 1752462 / 2496876 | 707 / 365412 / 2843616 | 406 / 610441 / 198820 | 318 / 272256 / 224238 | 1 / 557 / 624 | 57572 / 87861 |
| 1 | 8 | 1 | 3033 / 1754194 / 2495189 | 715 / 369753 / 2850502 | 403 / 578260 / 196664 | 333 / 285063 / 234780 | 0 / 0 / 0 | 57572 / 89308 |
| 1 | 8 | 2 | 3013 / 1742654 / 2480352 | 707 / 365412 / 2840992 | 402 / 587641 / 196176 | 330 / 282492 / 232662 | 0 / 0 / 0 | 57572 / 89469 |
| 1 | 8 | 5 | 3025 / 1749735 / 2488237 | 707 / 365412 / 2830024 | 402 / 629323 / 196868 | 317 / 271393 / 223526 | 1 / 557 / 624 | 57572 / 90131 |
| 2 | 0 | 1 | 3005 / 1738023 / 2468414 | 707 / 365412 / 2854585 | 404 / 577593 / 197152 | 332 / 284224 / 234092 | 0 / 0 / 0 | 57572 / 87358 |
| 2 | 0 | 2 | 3007 / 1739076 / 2476708 | 707 / 365412 / 2866390 | 405 / 584826 / 198332 | 331 / 283355 / 233374 | 1 / 557 / 624 | 57572 / 87449 |
| 2 | 0 | 5 | 3035 / 1755279 / 2494665 | 715 / 369753 / 2830895 | 402 / 605664 / 196176 | 333 / 285063 / 234780 | 0 / 0 / 0 | 57572 / 87861 |
| 2 | 8 | 1 | 3015 / 1743757 / 2484075 | 707 / 365412 / 2813564 | 401 / 577681 / 195688 | 331 / 283355 / 233374 | 0 / 0 / 0 | 57572 / 89308 |
| 2 | 8 | 2 | 3011 / 1741539 / 2475525 | 707 / 365412 / 2842123 | 402 / 588852 / 196868 | 317 / 271393 / 223526 | 1 / 557 / 624 | 57572 / 89469 |
| 2 | 8 | 5 | 3038 / 1757115 / 2497388 | 715 / 369753 / 2805897 | 402 / 628136 / 196176 | 332 / 284210 / 234078 | 0 / 0 / 0 | 57572 / 90131 |

No incomplete HTTP transfer was recorded in the completed arms. In one administrative LIST phase, 39 proxy HTTP completions versus 40 upstream operation completions show why snapshots must not be equated at a phase boundary. The client and SlateDB worker use zero configured per-call retries, but recovery Admin has a separate default policy; the [correction](retry-accounting-correction.md) and [Admin fault evidence](admin-retry-40c7ccb.md) describe the scope. Total attempts cannot generally be attributed to retries or independently scheduled work. The original 5 Hz comparison and incomplete 10 Hz run are separate evidence; the earlier 10 Hz miss remains unresolved. These local synthetic measurements do not establish production readiness.
