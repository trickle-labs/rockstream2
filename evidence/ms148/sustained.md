# MS-148 · Fixed-cardinality evidence

[Resource contract and obligations](../../docs/planning/ms148.md#ms-148-resource-contract) · [Investigation and registrations](https://github.com/trickle-labs/rockstream2/issues/773) · [Production enforcement](https://github.com/trickle-labs/rockstream2/pull/849) · [Cold refusal verification](https://github.com/trickle-labs/rockstream2/pull/850) · [Live schedules](https://github.com/trickle-labs/rockstream2/pull/851) · [Long fixture](https://github.com/trickle-labs/rockstream2/pull/852)

**Result (historical SlateDB 0.18.1 snapshot).** Assisted developer-profile operation completed three consecutive windows in all six live comparisons and all 14 supervised component repetitions. All six uninterrupted live comparisons stopped before one window. Keep supervision, the current bounds and stock SlateDB. The result is conditional on the [operating assumptions](../../docs/planning/ms148.md#safety-and-conditional-progress). At capture time, the late Renew defect, milestone acceptance, deployment and immutable-grant cutover remained open. *Subsequent disposition (preserved without altering the `0.18.1` histories):* MS-148 was [formally accepted](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8164068114) at `3ebef967` with the [immutable subscription correction](README.md#immutable-subscription-correction); on SlateDB `0.19.0`, scoped recovery fixes [#900](https://github.com/trickle-labs/rockstream2/issues/924#issuecomment-8292156832) and [#901](https://github.com/trickle-labs/rockstream2/issues/924#issuecomment-8299163913) are accepted and parent `#727` is closed, while these three-window endurance runs remain `0.18.1` evidence only (see [MS-153 closeout](../../docs/planning/implementation-plan.md#ms-153--architectural-closeout-and-roadmap-disposition)). Deployment remains unqualified.

## What the histories measure

One owner, one outstanding offer and fixed source cardinality. The seed has sequence 1. PostgreSQL cuts are LSNs. Every 32nd sequence moves order 101 to the other customer and the next moves it back. Alternate the amount throughout the three windows including moves. In the 33 subsequent live changes move both orders away one at a time and restore them, preserving amounts for those four changes. This charges 138 rows in live continuation versus 134 on the component schedule. Each complete update charges a new head, order, paired key and one or two changed Sales keys. Verify the dispatched WAL delta at the accepted cut. Owner, seed, Build, retirement, Ack, duplicate and projected work earn no window credit. For these inputs sequence 2,018 closes the first window, 4,035 the second and 6,052 the third. Each gets 8,194 ordinary debits, including its two-row overshoot once. A further 33 changes test renewed capacity. In interruption follow-ups move orders 101 and 102 away, return only 101, then delete 101 and insert 104 for customer 9 in the same PostgreSQL transaction. The 33 follow-ups charge 5 + 5 + 5 + 7 + 29 × 4 = 138.

The ordinary arm has no client. Lifecycle adds a transactional Sales client and Q4 replacement. Per window activate one Build, cancel a second and Drop then rebuild and activate. Delivery controls and the request to retire B cost versions independently. Compare both classes at each size. Every cold open starts with a different owner, verifies the durable source cut and selected versions, then processes new work. A supervised run includes its service interruptions and waits. An uninterrupted cutoff records the first limit without sending through it.

## Component results

The [driver](../../crates/rock-cli/src/native/online/tests/ms148_windows.rs) uses production admission and batches, registry SlateDB and a bounded memory store. The [checker](windows.py) independently computes charges and expected results. It joins selected SST and suffix counts, version and typed identifier balances, exposure, deletion, generations, delivery and resumed offers. These histories have neither PostgreSQL feedback nor Silo latency.

All 14 supervised histories reached 6,084 changes and 24,716 ordinary debits apiece. Three runs each at 32 and 1,024 rows per workload, one each at 256. The table shows the first pair at each size. Outer time includes setup and process exit. Service share uses the driver's interval through first verified continuation. Other pauses include online pressure and preventive pre-B collections. SST deletions are cumulative. Peak and settled maxima are componentwise.

| Rows | Arm | Outer s | Reopens | Other pauses | Service share | SST deletions | Peak objects / bytes | Settled objects / bytes | Minimum reopened versions available |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | Ordinary | 318.165 | 6 | 29 | 7.539% | 1,899 | 395 / 677,303 | 9 / 11,864 | 8,137 |
| 32 | Lifecycle | 620.272 | 6 | 60 | 4.356% | 3,824 | 397 / 782,820 | 13 / 25,052 | 8,135 |
| 256 | Ordinary | 307.566 | 6 | 27 | 8.394% | 1,899 | 395 / 891,897 | 10 / 31,157 | 7,916 |
| 256 | Lifecycle | 615.657 | 6 | 60 | 3.897% | 3,823 | 397 / 1,023,137 | 13 / 40,591 | 7,911 |
| 1,024 | Ordinary | 314.001 | 6 | 27 | 8.459% | 1,899 | 395 / 1,651,525 | 10 / 85,256 | 7,147 |
| 1,024 | Lifecycle | 621.573 | 9 | 58 | 6.181% | 3,829 | 397 / 1,908,996 | 10 / 87,243 | 7,144 |

Across the 14, every verified return restored at least 1,065 versions. At target size the minimum gain was 2,055 ordinary and 5,454 lifecycle. Each target lifecycle history charged 9,216 B writes and 9,216 retirements. Maximum selected versions 1,049, surviving heads five, recovery work 707,052,173 and process-group RSS sample 52,032 KiB. The largest effective settlement was 13 objects or 94,573 bytes. Window-three to window-one settlement duration ratios ranged from 0.9983 to 1.0028. These comparisons do not price a cloud service.

In two additional 1,024-row histories interrupt at the first or third crossing. The duplicate had exactly one effect including the first application. Both verified the 33 further changes, with 8,328 and 24,716 ordinary debits respectively. Across all 16 histories the settlement joins identified 423 surplus SST observations. Every one with a later settlement disappeared by that settlement. One ineligible file remained at the last settlement and final inventory of each initial 32 and 256 lifecycle history and first-window replay. No later settlement credit for those three. The 33 subsequent updates are a separate check.

### Limits and failures

The [pressure trials](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8154083416) reached 1,536 physical objects. At 32 and 1,024 rows, ordinary action 782 had not committed. On the lifecycle schedule the data at cut 389 was already published when Ack refused. Reconstruct from cold objects, redeliver that cut to the same sink, then retry Ack request 390 before any new registration. At 256 both stops preceded publication. The verified cold histories continued through 33 further changes. A full first-window claim would be wrong for any of those controls.

Keep the [original mislabelled Ack failure](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8152544104), [diagnostic stack overflow](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8152920967) and [missing failed monitor receipt](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8153987708). The corrected test path boxes large futures, distinguishes pre-publication and Ack refusal and verifies the required monitor result. The archived original failures do not earn coverage. The first lifecycle failure needed separate cleanup of four synthetic files. Its cleanup receipt records zero remaining. The [repeat forecast stop](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8155405678) occurred before launch. Pricing the largest observed 32-turn cost across all offsets kept the slow turn and service reserves, without changing the absolute deadline.

### Stock recovery boundaries

The gated [selector](../../crates/rock-cli/src/native/online/tests/ms147.rs) invokes [reconciliation](../../crates/rock-cli/src/native/online/tests/ms148_recovery.rs). At 888, 889 and 1,024 it reaches Low/200, writes and cancels two distinct Builds, checks N live B keys then zero each time and applies the next update. At Low/136 check the cancelled operation, zero B keys, Sales, snapshot delivery and one more update. These are production-path Rust histories. The live three-window qualification uses the three planned sizes. Other selector branches exercise an inherited worker, pending and overlap recovery, interrupted startup, retry at the exact work boundary and refusal one short. The [six-Ack test](../../crates/rock-cli/src/native/online/tests/ms148_acks.rs) joins snapshot and tail control demand to subsequent data.

The [seven-L0 cases](seven.py) on `cfcca7b4` after 64 interrupted owners completed two merges each. Startup work alone, in PUT attempts / charged bytes, measured 22 / 178,079 (jobs), 23 / 178,948 (delay), 25 / 258,178 (reject) and 31 / 418,362 (three). Even the largest leaves 23 attempts and 5,873,094 bytes of the 54 / 6 MiB pool. Keep WAL, control and close charges separate. The delay case retained unconfirmed attempt 802. The ledger does not release its cost on absence. Construction mutations, omitted observations and forged success must fail. See the [registered runs](https://github.com/trickle-labs/rockstream2/issues/773) and [implementation verification](https://github.com/trickle-labs/rockstream2/pull/849). Delayed or rejected output is bounded evidence on these histories only.

## Source and mapping

[Phase B](https://github.com/trickle-labs/rockstream2/pull/848) ran 14 histories on PostgreSQL 18.7 and pinned Silo. The historical control32-0 reference seeded 31 rows, reached 32 and passed all 12 changes. The separate handoff fixture used 32 rows. The maximum through cleanup was 4,314 requests, one more than the penultimate observation. Snapshot handoff S → X → Y, post-ready comparison, lost selected seed response and interruption before feedback completed through a distinguishing deletion. Dropping the seed before dispatch left no selected predecessor. Continued service was forbidden. Both stable-schema queues reached the third transaction. Check exact feedback against the confirmed slot position, source receipt and independently recomputed SQL results.

Switching replica identity from FULL to DEFAULT and back restored the original catalog. Distinguishable relation flags led to refusal after A. Column replacement across attribute numbers 3 → 4 → 5 produced identical relation payloads but could not restore the original catalog. That mismatch stopped startup before selection and reconnect at the seed, before further feedback. A matching final catalog cannot independently exclude the intervening mapping. Retain exclusive no-DDL administration. The wrong fixed mapping was rejected. The separately supported nullable replacement passed. This leaves unattended DDL continuity unqualified. The independent control and [registered commands](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8151491480) use 94a4d348. The original private MS-147 trace was unavailable for a new byte-for-byte replay. Preserve the [earlier exact replay](README.md#reproduction-and-scope) and the new small reference as distinct evidence.

### Interrupted comparison at 256

Keep the [interrupted ordinary history](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8158214652) separate. It verified 1,119 offers through LSN 25,509,432. Two upstream GET replies were lost. The proxy observed RemoteDisconnected on a fresh connection. Which hop disconnected is unknown. The WAL 1122 PUT received HTTP 200. The last charged manifest PUT (447) never went upstream. All 4,566 forwarded mutations had replies. A downstream transport counter of zero missed both lost reads. The sticky error stopped the fixture, and strict reduction rejected it. A supplementary census checks both lost operations and incomplete wire responses at nonfault process drains and store closes, including deliberate counter mutations. Its initial one-drain assumption failed on multiple worker launches. Require one drain per start on nonfault histories only.

Under exclusive fixture custody the inventory agreed with the final proxy observation. Preserve all 50 objects (133,913 bytes) and charge the 51 extra cleanup reads. Verified teardown destroyed the random subscription key. The [production verifier refused](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8158496239) for missing configuration. Opening an isolated writable in-memory copy using stock SlateDB selected manifest 446 with four suffix WALs. The physical comparison matched source, mapping, receipt for XID 1880 at LSN 25,509,600, all 256 images and six SQL result sets. Omitting WAL 1121 from a second copy triggered the missing-WAL refusal. The time wrapper failed on a sandbox sysctl after the comparison passed. The same test binary passed with child RSS 29,130,752 bytes measured by getrusage. Final feedback, authentication and live continuation remain unknown for this interrupted attempt.

The [fresh uninterrupted comparison](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8158515037) used another lineage. Reserve 188 seconds through cleanup on the first and charge 143 seconds on the second in the same allocation. At update 1,920 the remaining 129 allowed update 1,921. It left 125. Stop before offering another transaction.

### Interrupted lifecycle at 256

Two full windows and 3,034 ordinary debits into window three, 4,781 verified changes in the [original attempt](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8159087885). Commit to PostgreSQL and read-model verification are separate. WAL 9669 and confirmed LSN 26,145,776 corresponded to sequence 4,783 and XID 5542. No verified read or Ack for change 4,782. Six WAL deletes (9596–9601) had ambiguous outcomes. A further 56 were unsent. No uncertain PUT. Stop and withhold takeover.

The [offline comparison](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8159133617) used the captured objects and another copy omitting the six WALs. Both authenticated at the observed clock on isolated stock writable copies. Manifest 3871, replay floor 9667, epoch six, two suffix files and 7,912 versions free. The recovered images, groups, Q4 generation nine, tail 4,782–4,783 and request 4,858 through 4,782 on generation 26 agreed. Expiry requires a new snapshot. This establishes a reconstruction comparison only. It gives no authority to reuse that installation.

[PR #853](https://github.com/trickle-labs/rockstream2/pull/853) bounds upstream connection reuse for long Silo fixtures. Discard idle EOF, never resend a dispatched operation. The [new lifecycle history](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8159349677) saw 1,281 fresh and 142,644 reused connections by request. Charge 993 s including verified teardown for the failure and 918 s for the independent history (917 s measured outer plus one second for clock granularity). Keep both raw traces. No pooled timing or claim that reuse eliminates disconnects.

## Live controls

The 32-row and [target prefixes](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8159814767) use 12, 32 and 96 changes each for ordinary and lifecycle. Delivery alone and manual lifecycle use 12. Target automatic lifecycle at 96 verified 390 data debits, three Build groups, midpoint service, 3,677 product requests and 946,530 mutation-accounting bytes. Compare manual with automatic on equal cuts. Automatic completion requires tick progress without the manual fault setting. Separate timeout histories rejected stale activation. At 256 each of 32 separate one-key inert transactions touched no matching orders. The 1,024 variations exercised 16 keys and 32 orders separately. At 32, test protected View retirement and release, the L0 trigger and the independent contention control with no missed slots. The stalled control held compaction while four further offers ran. None receives window credit.

The [first delivery-only prefix](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8153323219) failed. Physical deletion by 3.508 s did not establish timely settlement. By the fifth poll the interval was already 13.713 s, past 12 s. The final observation was at 17.193 s. All 164 mutations resolved and verified teardown finished within 151 s of launch. No credit. The reviewed schedule permits one early check for exact required inventory without surplus, pending work, checkpoint or suffix. The same deadline applies through final exposure. The earlier failure still fails replay.

### Cold interruptions

Each case uses a separate isolated installation at 32 and again at [1,024](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8159934219). All 48 completed 33 distinguishing transactions including a same-transaction delete and insertion. Require Sales and applicable Q4 parity including disappearance of the last match, successful feedback, exact delivery when registered, and a final physical comparison. The [schedule and independent replay](../../scripts/native_ms148_interrupt.py) distinguish worker death, custody, resolved operations, expiry, selection and continued processing.

| Boundary | Cases | Observation |
| --- | --- | --- |
| Source and predecessor | seed, after, held | Rebuild from selected objects before releasing catch-up. Refuse takeover during the hold. Check slot ownership before feedback separately in the [wire test](../../crates/rock-cli/src/native/cdc.rs). |
| Physical funding | refusal, pressure | Refusal returned rejected with no WAL. Pressure cancelled a pending Build on cold recovery and interrupted the next before pending admission. Both retired 135 eligible SSTs, kept the age sentinel and admitted a new Build. |
| Lifecycle | build, tail4, inline, cancel, activate, drop, rebuild | Preserve pending or exact terminal state and generations, reject stale operation. Charge fifth-change cancellation separately. |
| Storage | flush, output, selected, drain, owner, fence, dependency | Confirm selected state and disposal or protection through recovery. A denied required object blocked readiness until restoration. |
| Delivery | lag3, lag4, sink, renew-drop, absolute | Preserve retained positions and sink identity or require explicit expiry and resnapshot. |

At 32 and 1,024 the protected lag-three pins lasted about 341 and 240 ms. The dropped Renew was definitively unsent. The same request succeeded about 0.634 and 0.803 s after registration respectively. For absolute expiry, successful controls at 35.037 and 66.042 s preceded expiry observed at 120.661 s. At target these ages were 35.041, 66.060 and 120.666 s. The second relative deadline was still in the future. No resetting the lease origin at cold open.

The [late Renew incident](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8119277412) remains a counterexample for the wider delivery contract. Hold a request sampled two milliseconds before expiry H and advance the test clock at the nonempty WAL create. At H and H+1 it returned renewed and cold recovery reported a live client. Both should be expired. Compare the valid H−1 outcome and rejection when first sampled at H. The [decision analysis](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8119845938) explains why a client-side time check alone cannot authorize selection. Keep that gate separate. The long histories cancel at acknowledged cuts and verify new generations. Neither this rotation nor a dropped request resolves a late selected write.

## Repeated live operation

Use PostgreSQL 18.7 and Silo on a private Docker network. One clean lineage per arm, full SQL rows from an independent connection, no intervening reseed. Physical settlement and exclusion are part of the measured service interval. Before each supervised offer check version, WAL and sequence reserves, Build and data admission. Collect at pressure or before Build above 60 objects or at 28 MiB. Reopen at the projection guard and each crossing. Stop admitting during closure. Require predecessor exclusion, no outstanding mutations, confirmed slot position and an eligible drain if needed. Compare the cold selection with the observed prior selection. Include 1.2 s of deliberate wait and verify a new offer. The [driver](../../scripts/native_ms148_sustain.py) and [independent replay](../../scripts/native_ms148_reduce.py) enforce the schedule.

### Uninterrupted comparison

All six stopped before the first window. Each has one cutoff and no in-place resume. A failed projection stops before the next offer. Here versions left means 8,192 less actual debits through the last accepted control. An application refusal has zero version charge.

| Rows | Arm | Changes | Ordinary debits | Remaining | First limit |
| ---: | --- | ---: | ---: | ---: | --- |
| 32 | Ordinary | 1,976 | 8,026 | 127 | Next data needs 129 |
| 256 | Ordinary | 1,921 | 7,804 | 125 | Next data needs 129 |
| 1,024 | Ordinary | 1,732 | 7,036 | 125 | Next data needs 129 |
| 32 | Lifecycle | 1,542 | 6,264 | 124 | Next data needs 129 |
| 256 | Lifecycle | 673 | 2,734 | 3,996 | Second Build refused on physical projection |
| 1,024 | Lifecycle | 673 | 2,734 | 1,692 | Second Build needs 2,829 versions |

At 256 the guarded inventory was 136 objects, 355,812 bytes with zero replay suffix files and the other funding check true. The object test needs 136 + 441 + 8 × 120 strictly below 1,536. The actual sum is 1,537. At 1,024 the same prefix spent 1,031 seed, 2,050 Build and Activate, 2,734 data, 673 Acks and 12 registration controls. The two equal-length runs stopped for different reasons.

### Assisted results

All six supervised histories completed 6,084 verified changes apiece, 8,194 ordinary debits per window plus 138 in continuation. No refused offer or missed delivery in these histories. Every lifecycle arm acknowledged 6,084 updates. Snapshot registrations numbered 33, 32 and 32 in ascending size order. At 1,024 the nine Build transactions charged 9,225 versions. Six activations and three cancellations charged 6,150 and 3,075 including retirement. Three Drops cost one each. After all 33 additional changes 6,986 versions remained on this writer.

Elapsed time runs from the schedule record through the final result. Pauses include service and preventive collections through the next verified offer, with overlapping intervals counted once. Settlement ratio divides third crossing time by first. The last three columns show the minimum gain per reopen, minimum new writer balance and largest logical recovery activation charge. Use the individual [receipts](receipts.tsv) for requests and outer times.

| Rows | Arm | Elapsed s | Reopens / settlements | Paused | Ratio | Minimum gain | Minimum free | Recovery |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | Ordinary | 476.655 | 6 / 8 | 5.653% | 0.6920 | 1,049 | 8,140 | 357,270,913 |
| 32 | Lifecycle | 934.260 | 6 / 14 | 4.773% | 0.5093 | 3,316 | 8,144 | 357,305,135 |
| 256 | Ordinary | 467.571 | 6 / 7 | 5.046% | 0.7157 | 1,284 | 7,916 | 420,135,015 |
| 256 | Lifecycle | 912.166 | 6 / 14 | 5.692% | 0.9918 | 4,873 | 7,925 | 417,390,011 |
| 1,024 | Ordinary | 456.818 | 6 / 8 | 7.393% | 0.5320 | 2,056 | 7,148 | 698,001,172 |
| 1,024 | Lifecycle | 915.335 | 9 / 14 | 5.883% | 0.9919 | 5,457 | 7,152 | 696,625,506 |

At target the combined delivery and lifecycle workload added 458.517 seconds and 71,341 product requests on the same number of verified changes. Gross SST PUT bodies increased from 31,807,332 to 66,667,775 bytes. These include flushes and merges. Gross successful delete preimages through the last observed mutation boundary were 48,343,062 and 105,139,062 bytes across all classes. These are cumulative traffic measures. Live target peak worker RSS was 53,723,136 bytes across the pair. Each of the 39 supervised reopen observations had at most 194 attempts and 18 posted writes / 85,493 bytes at its first ledger observation, including the owner path. The largest logical recovery charge leaves 1,091,224,982 of 1,789,226,154. Observe the target lifecycle ready tail passing 136 → 72 → 392 → 328. Across all six lineages the minimum identifier-only horizon computed below is 1,704, with sorted-run surplus at least 4,294,959,576.

### Reclamation

Peak is physical inventory over the run. The next column is the largest effective charge at any settlement. The last four columns are effective objects / bytes at the three crossings and after the 33 changes. Maxima are componentwise. Exposure includes dispatches after the pre-list confirmation sample.

| Rows | Arm | Retired L0s by window | Peak | Max settled charge | First | Second | Third | End |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | Ordinary | 504 / 504 / 504 | 387 / 695822 | 14 / 20774 | 11 / 17138 | 9 / 15077 | 8 / 12783 | 8 / 11281 |
| 32 | Lifecycle | 1023 / 1024 / 1023 | 392 / 794878 | 21 / 30743 | 12 / 17549 | 11 / 15804 | 9 / 14996 | 7 / 11113 |
| 256 | Ordinary | 504 / 504 / 504 | 300 / 705112 | 11 / 31461 | 10 / 31384 | 10 / 31406 | 8 / 28099 | 8 / 26946 |
| 256 | Lifecycle | 1021 / 1024 / 1021 | 393 / 1024375 | 21 / 43384 | 14 / 33915 | 16 / 36566 | 12 / 32103 | 9 / 30207 |
| 1,024 | Ordinary | 506 / 506 / 503 | 384 / 1664967 | 14 / 90337 | 8 / 80679 | 9 / 81893 | 12 / 87663 | 7 / 79796 |
| 1,024 | Lifecycle | 1022 / 1023 / 1023 | 391 / 1782120 | 14 / 89267 | 14 / 88061 | 11 / 85662 | 9 / 82764 | 9 / 85895 |

Each of the 18 live crossings had one manifest, one compactions record with a completed job, one WAL file, one run SST and zero to three L0 files. At 1,024 the ordinary and lifecycle runs required 35 and 45 collection polls respectively. The longest collection through exposure across the six runs was 4.530 s rounded up. All 65 supervised settlements met the historical physical comparison. At most nine objects and 85,895 bytes were present. Effective charges reached 21 at three intermediate lifecycle settlements, above the historical object target, within 64 / 8 MiB. No pending deletion, eligible obsolete SST, active job, checkpoint or protected manifest remained at these barriers. Each of 13 surplus SST observations with a later barrier disappeared by that barrier. The remaining three were ineligible at the final observation of both 32-row runs and 256 ordinary. No eventual-deletion claim for those. No prior-window surplus survived to the next crossing. The shorter refusal and synthetic pressure controls separately required survival of the age sentinel across two barriers.

### Timing

Milliseconds as median / p95 / maximum. Each of the first two timing columns has 6,084 samples per run. Estimate commit to verified read using the PostgreSQL commit timestamp and local verification wall clock less monotonic post-read time. This depends on wall-clock alignment. Completion includes receipt and parity checks plus sink and Ack where subscribed. Neither timestamp isolates publication or sink application. Service timings are monotonic over the reopen counts above.

| Rows | Arm | Commit to read | Commit to completion | Service start through next verification | Cold open |
| ---: | --- | --- | --- | --- | --- |
| 32 | Ordinary | 36 / 423 / 1102 | 36 / 423 / 1102 | 3761 / 5619 / 5619 | 289 / 1039 / 1039 |
| 32 | Lifecycle | 40 / 455 / 1817 | 76 / 509 / 1863 | 4190 / 6570 / 6570 | 331 / 1214 / 1214 |
| 256 | Ordinary | 37 / 414 / 1109 | 37 / 414 / 1109 | 3787 / 4662 / 4662 | 301 / 973 / 973 |
| 256 | Lifecycle | 40 / 449 / 1128 | 73 / 498 / 1154 | 5856 / 6254 / 6254 | 327 / 349 / 349 |
| 1,024 | Ordinary | 35 / 414 / 1062 | 35 / 414 / 1062 | 5847 / 5976 / 5976 | 366 / 944 / 944 |
| 1,024 | Lifecycle | 41 / 458 / 1172 | 73 / 519 / 1198 | 4943 / 6133 / 6133 | 370 / 986 / 986 |

At target the separate monotonic read-through-delivery check cost 32 / 51 / 353 ms. Among the 48 interruption cases the largest observed reopen was 8.638 s rounded up. Excluding the intentional absolute-expiry wait, the longest worker exit through first verified change was 8.732 s rounded up. The two absolute-expiry schedules took 54.585 and 54.709 s over that interval. The dependency denial has no matching predecessor exit sample.

Isolated publication and sink application latencies are unknown. The monotonic upper bounds below include verification work. Each triplet again gives median / p95 / maximum in ms, rounded to tenths. The second endpoint includes delivery checks and Ack for lifecycle. Ordinary has no sink. Every uninterrupted row excludes its single cutoff from the sample. No suppressed failed sample or imputed latency for work after a refusal. On short interruptions the atomic replacement has only an end-to-end observation. The archive retains separate inspection, open and first continuation samples where recorded. It does not isolate source catch-up, every drain phase or a first read timestamp after each crash.

| Rows | Arm | Mode | n | Offer to verified read | Offer through checks |
| ---: | --- | --- | ---: | --- | --- |
| 32 | Lifecycle | Assisted | 6,084 | 41.7 / 456.5 / 1818.3 | 77.2 / 509.9 / 1864.3 |
| 32 | Lifecycle | Uninterrupted | 1,542 | 42.8 / 450.4 / 1039.3 | 79.1 / 495.4 / 1064.9 |
| 32 | Ordinary | Assisted | 6,084 | 37.4 / 423.6 / 1102.5 | 37.4 / 423.6 / 1102.5 |
| 32 | Ordinary | Uninterrupted | 1,976 | 37.2 / 427.0 / 1056.0 | 37.2 / 427.0 / 1056.0 |
| 256 | Lifecycle | Assisted | 6,084 | 41.2 / 449.8 / 1128.5 | 74.4 / 499.6 / 1155.2 |
| 256 | Lifecycle | Uninterrupted | 673 | 41.1 / 476.7 / 964.1 | 74.9 / 520.4 / 990.8 |
| 256 | Ordinary | Assisted | 6,084 | 38.3 / 414.5 / 1109.6 | 38.3 / 414.5 / 1109.6 |
| 256 | Ordinary | Uninterrupted | 1,921 | 38.6 / 420.2 / 998.9 | 38.6 / 420.2 / 998.9 |
| 1,024 | Lifecycle | Assisted | 6,084 | 42.0 / 458.7 / 1172.8 | 74.2 / 520.3 / 1199.3 |
| 1,024 | Lifecycle | Uninterrupted | 673 | 41.5 / 440.9 / 1126.3 | 74.2 / 488.7 / 1152.2 |
| 1,024 | Ordinary | Assisted | 6,084 | 36.0 / 415.0 / 1062.4 | 36.0 / 415.0 / 1062.4 |
| 1,024 | Ordinary | Uninterrupted | 1,732 | 34.1 / 419.9 / 936.1 | 34.1 / 419.9 / 936.1 |

## Safety and the condition for another window

The [resource table](../../docs/planning/ms148.md#funding-and-enforcement) separates the 384-object preventive collection from ordinary pressure at 1,536 and the strict hard stop at 2,560. Corresponding byte thresholds are 80, 160 and 256 MiB. A settled return must meet 64 objects and 8 MiB, including protected state. Ordinary versions are independent of physical space. In particular a small inventory cannot pay for a missing terminal batch.

1. Start with verified selected objects and a complete WAL suffix. Check source, seals, SQL definition, generations and replay before readiness. Only one owner may advance them. A data batch selects images, groups, receipt, delivery and lifecycle effects together. Durable selection precedes feedback. A lost reply requires resolution at that cut. The worker cannot reconstruct an acknowledged prefix by asking PostgreSQL or the client to supply it.
2. [Admission](../../crates/rock-cli/src/native/recovery_budget.rs) checks each resource independently. A writer starts with the verified balance and subtracts actual distinct non-owner records once. The balance stays conservative through overwritten rows, flush and deletion. A poll cannot mint credit. Keep six changed Acks, next data and cancellation funded on the pending path, including sequence and WAL demand. [Dispatch](../../crates/rock-cli/src/native/recovery_dispatch.rs) charges even abandoned attempts. Confirmations sampled before inventory can cause temporary overcounting. Uncertainty cannot release an unobserved write.
3. At pressure, stop new offers. Charge terminal work or preserve the intent through recovery. Exclude prior senders, reconcile mutations, resolve the selected state, then use a legal drain or stock open. Never infer finality from worker death or a missing key. A read reply can be discarded after exclusion. A late orphan create could spend space again after GC and local loss. This profile requires finality for those mutations too. The proxy witnesses this only under the declared single-sender custody and forwarding assumptions. Ordinary object storage by itself provides no such supervisor.
4. A collection needs a fresh eligibility decision. Keep checkpoint references, selected objects, pending work and live obligations. Deletion earns physical space only on confirmation. A verified reopen can now reduce the writer charge to the independent selected count. A readiness response checks only part of admission. At a counted return require no unresolved intent, recheck successor, terminal, identifier and physical funding, project the next operation and verify its execution. Live records use the fresh production scan of manifest-selected SSTs and the suffix, separate from the writer balance. The component checker also joins keys and sequences independently. Ledger, lineage and reference commands are gated diagnostics. A legal open without enough recovered capacity ends the episode at a limit. For the same workload the restored conditions admit the next segment by the same checks. The demonstrated continuation includes actual distinct changes and, where registered, sink application and Ack.

This is a conditional return argument. It needs fair scheduling, finite protection and expiry where required, continuous qualified time, a merge opportunity when needed, exclusive no-DDL administration, finality and a sufficiently long interval of bounded successful service after at most one interruption per episode. An outage suspends the worker with its durable obligations. No automatic execution loop or authorization recycling. A supervisor must establish those conditions before another attempt. Failure to return on the healthy schedule counts against progress. Ordinary random SST identities require fresh entropy and stock uniqueness. The evidence cannot establish independence of future entropy, future service times or provider quiescence.

### Scope of the model and identifier calculation

[Quint lifetime](../../models/g2/maintenance.qnt) projects two debits per writer, one protected version, an unfinished job and at most one interruption. Each nonterminal step before verified return decreases the rank from writer 9 through debt, merge, uncertainty, reconciliation, expiry, selection and collection. Only verified return restarts this descent. The separate limit and completed states permit stuttering. No fair active cycle can strand eligible debt in this projection. A lack of service can reach the limit. The six executable cases include two returns followed by a new debit, the low-L0 limit and four negative controls for early credit, lost protection, missing cleanup and stalled selection. The G2 run includes simulation (1,000 samples, seed 0x22d) and bounded Apalache through 27 steps. These checks assume the modeled enabled steps. They do not verify SlateDB internals or establish unbounded liveness.

Identifiers remain finite. For each domain let H be the least observed remaining amount above its successor floor. The 128 WAL lookup allowance is already withheld. Reserve another twice-fresh vector conservatively. In manifest, compactions, writer epoch, compactor epoch, sequence, WAL and sorted-run order this is (17,676, 15,822, 288, 108, 609,148, 610, 16,038). This also covers the Low 136 to 72 threshold including two possible prune reservations. For an additional matched envelope budget 6,177 data plus as many Acks, 5,400 timed grants, 1,200 explicit maintenance grants (120 settlements with one maintain and at most nine collects), 361 rotations of three controls each (at least 15 s apart), 30 lifecycle grants, two initial grants and 24 service episodes with at most 14 grants each. These 20,405 grants round up to 21,000. This estimate is conditional on those counts and the stated timing and interruption bounds. Charge 120 per grant in each domain except 2,400 for sequence. Take the minimum over domains of floor(max(0, H − twice fresh) / (21,000 × charge)). The smallest component sorted-run surplus was 4,294,959,582, leaving 1,704 such envelopes by identifiers alone. Recompute on every return. This arithmetic does not promise that many successful runs.

## Disposition and follow-up

Apply each row to the corresponding histories in the [index](receipts.tsv) or the separate Phase B and Renew records below. A pass covers only the exercised obligations. A dash means the schedule cannot establish that obligation. A limit is a failed three-window result with the stopping guard identified.

| Schedule | L1 transaction | L2 protection | L3 funding | L4 cold | L5 source | L6 return |
| --- | --- | --- | --- | --- | --- | --- |
| Fixed-schema handoff and replay | Pass | — | — | Pass where selected | Pass | — |
| Schema controls | Pass for observed rejection or supported change | — | — | — | Pass under custody, unknown for unattended DDL | — |
| Component supervised and replays | Pass for deterministic log | Pass where applicable | Pass | Pass | — | Pass for recorded crossings |
| Component pressure | Pass through measured cut | Pass on recovered Ack | Pass | Pass on corrected continuations | — | Limit |
| Live uninterrupted | Pass through last accepted transaction | Pass where registered | Pass | — | Pass | Limit |
| Live supervised | Pass | Pass where registered | Pass | Pass | Pass | Pass with intervention |
| Short controls and interruptions | Pass at applicable cuts | Pass where exercised | Pass | Pass for verified continuations | Pass under custody | — |
| Failed diagnostics and censored runs | Unknown beyond verified prefix | Unknown | No qualification | Unknown | Unknown beyond verified prefix | Incomplete |
| Late selected Renew | — | Fail | — | Replays invalid grant | — | — |

No new application durability authority. The supported source sizes and bytes, formats and renewal semantics stay unchanged. Supervision costs real downtime and requires external evidence of exclusion. Do not deploy on the strength of successful local runs. Retain the [Renew hold](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8119508765) until the maintainer decides how to establish eligibility at selection, account for older grants and fund missed timed actions. Recheck lost and delayed selection against the original clock and review the affected delivery guarantees before broader qualification. Phase B's registered fixed-schema and negative mapping schedules are complete. For wider schema support first establish relation incarnation and mapping across the whole queued interval, then repeat the indistinguishable-history controls before allowing DDL. Human milestone review remains necessary. No production or general availability claim.

## Reproduction and custody

[Design](https://github.com/trickle-labs/rockstream2/pull/847) · [Source](https://github.com/trickle-labs/rockstream2/pull/848) · [Runtime](https://github.com/trickle-labs/rockstream2/pull/849) · [Cold controls](https://github.com/trickle-labs/rockstream2/pull/850) · [Live driver](https://github.com/trickle-labs/rockstream2/pull/851) · [Sizing](https://github.com/trickle-labs/rockstream2/pull/852) · [Transport](https://github.com/trickle-labs/rockstream2/pull/853) · [Results](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8161120057)

All C/D live runs use gated binary SHA-256 `bda76f6be210bf855cb3ed3fb998e17e11595afb0674807d2da50efec9b3ee45` from `748c5872`. Through `ead214d2` Rust differences are confined to tests. Use the recorded script revision for each invocation. [Stock check](stock.py) compares the lock and registry sources. Lock SHA-256 `693bb213b02f48afdc8568806bf4379492190c5e0c6bb70d956c8ca17f32a8f3`, SlateDB 0.18.1 `371b0832486277108a130202eb2ce404e5ac426edd1490b5b973ca2d561b6055`, object_store 0.14.3 `051c2a7c924939feca727590c50b06d1dbe6cd3842f017c5229980cfabbf9c89`. Silo `pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`. Use the [fixture procedure](../ms147/README.md) and exact [prefix](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8159814767), [interruption](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8159934219), [ordinary](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8160293836) and [lifecycle](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8160598300) commands. Fresh runs need new exclusive installations. Never import the original owner state.

The index covers all 44 component directories and 88 live attempts outside Phase B. Live exit 2 preserves an incomplete first limit. Diagnostic means no final campaign reduction credited in this index. A dash withholds a measurement. Follow-up columns count only post-barrier changes on the interruption and stalled schedules. Outer times use component process elapsed or whole-second live launch/exit differences before separate cleanup. Mutation charge is fixture accounting, separate from body bytes. The conservative ledger charges 27,252 seconds of 48 hours, including 14 source slots at 480 s, all failed histories, cleanup and additional reserves. There were 74 further short attempts and 12 long allocations. Two long allocations at 256 include both a failed attempt through disposal and a separate lineage under the same time budget.

The private evidence roots under maintainer custody are `rockstream2-ms148-94a4d348` (14 source cases, 36-entry source manifest SHA-256 `bc973f4b1c67bb4f9ab86ce6b286a2e262a776caaf15e59a0f8443d4332df66a`) and `rockstream2-ms148-8558f098` (1,658 files, SHA256SUMS digest `ae88ee674271e3640a9397ccaf624dc073c1235751eba062ddc3b322165bba04`). Keep raw traces, binaries, failures, checksums, registration commands, reductions and capture inventories private. These are local archives. The checkout alone cannot reproduce measured timings or authenticate those files.

From a private working copy of the second bundle, verify the manifest digest and run the following offline with a clean checkout of `8558f098` at `http853`. The separate Phase B [report](../../scripts/native_ms148_source_report.py) requires the source bundle including both retained diagnosis directories outside the 36-entry manifest. The original traces identify the directories under `/private/tmp` and bind their contents by digest. Check custody there. Restore an isolated copy only to an absent path, with the same owner, mode 0700 and single-link regular files. Never replace existing files or edit the path in a trace. For the historical Renew comparison run `python3 -I -B oracle.py` from the second bundle's `renew-history` directory. All successful and first-limit C/D receipts must match canonical reduction byte for byte. Do not substitute a regenerated fixture for a missing trace.

```sh
shasum -a 256 --quiet -c SHA256SUMS
python3 -I -B receipts.py | cmp - receipts.tsv
python3 -I -B live-report853.py | cmp - report853.json
python3 -I -B supplement.py live891/*.summary live1f/*.summary live3b/*.summary live7d/*.summary live555d/*.summary live853d/*.summary | cmp - census.json
python3 -I -B wire2.py live891/*.summary live1f/*.summary live3b/*.summary live7d/*.summary live555d/*.summary live853d/*.summary | cmp - wire-all
python3 -I -B tables.py | cmp - reductions.log
python3 -I -B component-index.py $(python3 -c "import json; print(' '.join(json.loads(l)['name'] for l in open('comp16')))") | cmp - comp16
```

The component join checks the 16 successful long and interrupted summaries against the original trace hashes. Use the revision-specific registered commands including negative controls to regenerate those summaries. Live joins retain per-epoch budget and work samples, timing distributions, physical categories, deletion preimages, surplus, successor headroom and per-service comparisons. A physical listing or these independent reports cannot authorize a takeover.
