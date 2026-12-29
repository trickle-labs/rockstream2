# MS-106 LIST accounting

The [eight-LIST investigation](https://github.com/trickle-labs/rockstream2/issues/880) has two independent observations. A full monitor turn calls the store eight times in the [isolated worker test](https://github.com/trickle-labs/rockstream2/pull/881). The archived HTTP request lengths also fit that plan. Keep the current pressure checks and collection schedule. Compare **steady work plus its drain at the same window position** before claiming reduced work.

## What changes when the drain is included

The 89 completed arms cover the [two 5 Hz comparisons](read5-comparison.md), [HTTP](http-byte-comparison.md), [retry](retry-notification-complete-b62a44df.md) and the [first seven](instrumented-partial.md) and [remaining ten](instrumented-remaining-2bcff11.md) 10 Hz arms. The failed 10 Hz arm (repetition 1, zero unrelated pairs, two results) remains excluded. Each row below counts arms by completed upstream LISTs.

| Window | 233 steady + 48 admin | 241 steady + 40 admin | 241 steady + 48 admin |
| --- | ---: | ---: | ---: |
| First | 85 | 4 | 0 |
| Middle | 1 | 12 | 76 |
| Final | 70 | 7 | 12 |

In 23 of the 111 windows with 241 steady LISTs, the drain had eight fewer. The combined total was 281 in those cases, equal to all 156 windows with 233 steady LISTs. The other 88 windows totaled 289. Over three windows, five arms recorded 843, 80 recorded 851 and four recorded 859. These sums omit the intervals between windows, startup and recovery.

## Independent request-byte check

The archived plain cold update has one LIST of 480 request bytes. The [fixture](../../scripts/native_silo.py) uses a fixed-width bucket name. Relative to a root listing, the extra query text is `&prefix=` followed by `ms106-v1/<bucket>/<directory>/` with each slash encoded as three bytes. The [loopback client test](../../crates/rock-cli/src/native/overlap_tests.rs) checks these differences and forces a second page. Header sizes may change across builds, so use the 480-byte baseline only for these archives.

| Prefix | Added request bytes | Traversals in a full turn |
| --- | ---: | ---: |
| Manifest | 72 | 2 |
| WAL | 67 | 2 |
| Compaction metadata | 75 | 2 |
| Compacted SST | 73 | 1 |
| Root inventory | 0 | 1 |

The seven prefixed requests add 501 bytes. Under the single-page model, subtract 480 times the **observed wire count** from the request bytes and divide by 501. Compare that result to the number of groups of eight in upstream counts after subtracting 96 admissions and one observer sample in steady work. Admin includes two explicit collections with stats. The [historical monitor](https://github.com/trickle-labs/rockstream2/blob/f0a47a9fda73331f54ad135092b0d9fcafd4c3aa/crates/rock-cli/src/native/db.rs#L213-L285) ran collection on each tick.

| 54 windows per run, steady and drain | HTTP | Retry |
| --- | ---: | ---: |
| Upstream LISTs | 15,318 | 15,318 |
| Completed wire LISTs | 15,317 | 15,318 |
| Request bytes | 7,983,420 | 7,983,900 |
| Response bytes | 55,721,995 | 55,832,562 |
| Sweeps consistent with bytes | 1,260 | 1,260 |

Both runs fit 5,184 admissions, 162 stats, 108 explicit sweeps and 1,152 periodic full turns. These imply 5,184 + 162 + 108 × 7 + 1,152 × 8 = 15,318. The totals do not uniquely identify historical callers. No other archive in this replay provides per-window wire bytes.

The final HTTP drain at repetition 0, zero unrelated pairs and one result has 40 upstream completions and 39 wire completions. Its 21,225 request bytes equal 39 × 480 + 5 × 501. The difference from five full groups is exactly one root-sized request. Two handlers were active at the sample, which can include idle waits. The archive cannot locate the missing completion. Keep the one-page residual visible. All 36 wire-recorded recoveries have 13 LISTs and 7,027 request bytes each. Leave their 787 bytes above the root baseline unattributed. The following update has one root-sized request in HTTP and two in retry.

## Checking a current arm

Run `python3 evidence/ms106/reconcile_lists.py` from the repository root for the digest-checked replay. Run `python3 -B tests/test_ms106_list_accounting.py` for the replay and failure controls. The client test is `cargo test -p rock-cli --locked ms106_list_prefix_bytes_and_continuation -- --nocapture`.

The [current worker](../../crates/rock-cli/src/native/db.rs) normally follows a full turn with two inventory-only polls. In the existing bounded `--profile-reads` run, inspect `list_balance.phases` alongside `phase_ends`. The proxy records each phase timestamp under the same lock as its wire counters. Both workers report stages. The report counts completed stages, predicts one page per inventory, admission or stats and seven per collection, and subtracts that prediction from observed wire pages. A forced turn has two inventories. A pressure sweep inside admission, pagination, background work and work before either worker starts serving can all leave residuals. A stage spanning a boundary can produce opposite residuals in successive phases. Completion order controls the wire totals. Time overlap alone cannot assign callers.

For the live comparison, hold binary, repetition, unrelated pairs, results and window index fixed. Compare the workload, final stats and drain together, then inspect the whole arm including shutdown and cold recovery. Retain failed arms and compare against unprofiled controls. No active latency, cleanup or savings result follows from this replay.
