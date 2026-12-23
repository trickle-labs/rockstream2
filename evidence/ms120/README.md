# MS-120 online view lifecycle evidence

[Campaign 17](https://github.com/trickle-labs/rockstream2/issues/737#issuecomment-7994352541) completed all 67 cases with 346 endpoint drains. Every case verified cleanup. A final exclusive inspection found zero fixture containers and networks. This supports the [bounded development scope](../../docs/planning/implementation-plan.md#ms-120--online-view-lifecycle) on [664eca01](https://github.com/trickle-labs/rockstream2/commit/664eca01193fce4a0b3a78a574ae6c3a49c8762d). The [PR](https://github.com/trickle-labs/rockstream2/pull/739) records integration checks separately.

## Reproduction and custody

The [archive](17/) holds the exact [supervisor](17/watch17.py.gz), its matrix, per-case traces and [checksums](17/SHA256SUMS). The supervisor pins the detached clean checkout, tree digest from `scripts/check-native-replacement.py --print-source-pin` and binary. Each trace includes fixture settings, revision, binary digest, predecessor digest, phase timings, drain inventory and cleanup. Decompress before checking the chain. The supervisor enforced one common 45-minute deadline with a 675-second admission margin. [Original file times](17/times.tsv) record creation and last modification in Unix seconds. They corroborate 1,079 seconds from first creation to last write on the supervised host clock.

Apple M1 Pro, 32 GiB, arm64 Darwin 27.2, Rust 1.100.1, Python 3.9.6, Docker Desktop engine 29.10.1. Disposable PostgreSQL 18.7 over a private socket and Silo `pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329` on a dedicated non-internal bridge with loopback port. Outbound egress was unmeasured. For a new authorized run use a fresh directory, review the new pins and apply the linked isolation, stop, time, cleanup and evidence limits. The archived supervisor contains absolute paths and requires a new deadline.

```sh
cargo build --locked --offline -p rock-cli --features test-publication-gate --bin rockstream
cargo test --locked --offline -p rock-cli --bin rockstream --features test-publication-gate native::
cargo test --release --locked --offline -p rock-cli --bin rockstream native::
(cd evidence/ms120/17 && shasum -a 256 -c SHA256SUMS)
python3 -B evidence/ms120/summary.py evidence/ms120/17/*automatic*.jsonl.gz
```

Both native suites passed 198 tests each with 17 filtered. See the [guards and distinguishing tests](../../VERIFICATION.md#embedded-preview-obligations) and [Quint schedules](../../models/g2/README.md#ms-120-lifecycle-proposal). The 17 directed checks and 1,000 samples with seed 557 bound the model separately. Rust tests exercise the corresponding scenarios through actual guards, including stale epoch, equal rows with different support, a missing terminal reserve and the fifth transaction. The abstraction allows only one retained transaction.

## Outcomes

Suffix 0 uses two groups and 5 uses the overlapping five results. Each online configuration also admits the new COUNT. Each case ran once per specified configuration except the three paired automatic and race repetitions. The harness serializes PostgreSQL changes and compares exact boundaries, identities and [independent SQL bags](../../scripts/native_lifecycle_oracle.py) before continuing.

| Cases | Observations |
| --- | --- |
| 1–15 | [Predecessor controls](../../scripts/native_lifecycle_predecessors.py) include 32/33 rows, additive mapping and admission, writable 66, interrupted 67, 68, Low 577, MS-105 twins and outage and MS-106 group failures. |
| 16–21, 44–45, 54–55 | [Reclamation, retention, expiry and pressure](../../scripts/native_lifecycle_pressure.py) retained the old plan on cancellation. The fifth input cancelled with source progress preserved. The expired build recovered cancelled without new input. |
| 22–43, 48–51 | [Interruptions](../../scripts/native_lifecycle_faults.py) cover both configurations before admission, after durable admission, in backfill and catch-up, before activation and on both sides of activation, cancellation and drop. Cold inspection took 276–305 ms rounded. The pending build survived a dropped upload. A lost response recovered active. Each intentional remote fault left one incomplete PUT. The harness checked the next update. |
| 46–47, 60–61, 64–65 | [Races](../../scripts/native_lifecycle_costs.py) killed a worker with an old reader and a verified replacement. The old session ended on worker death. A fresh source-disabled inspection recovered the original active binding and a pending operation with three retained transactions, zero private progress and no valid proof. A new reader held the old result through selection. The next deletion verified indexed continuation. |
| 52–53, 56–57 | [W5](../../scripts/check-native-lifecycle.py) rejected switching at A and at C with the stale proof despite equal rows. Pinned absence and old results survived selection, drop and recreation until end. An unmatched negative order gained a customer after restart, separating COUNT from positive COUNT. A fresh reverse physical build then handled retraction. Schema controls refused incompatible initialization and live change. |
| 58–59, 62–63, 66–67 | Six automatic generations per fixture alternated scan and index. All 54 source transactions caught up. All sibling read samples passed. A separate two-second reader timeout returned explicit expiry. |

## Cost and limits

All times include fixture overhead. Rates describe short bounded windows on the gated debug build. In each of six races one new mutation arrived between replay turns while the old generation continued. Divide applied and arriving mutations by the same `replay_window.elapsed_ns`, including live reads, SQL and verification. All windows finished with zero outstanding mutations. Cold replay used all four retained slots. Another arrival before selection would require cancellation. Cold inspection through the first update after selection took 3.03–3.48 seconds including the supervised drain and age wait.

| Replay | Initial backlog | Elapsed ms | Incoming mutations/s | Applied mutations/s |
| --- | ---: | ---: | ---: | ---: |
| Warm | 2 | 153–238 | 4.20–6.55 | 12.60–19.66 |
| Cold | 3 | 159–246 | 4.07–6.30 | 16.29–25.21 |

Automatic runs offered 15 mutations in nine transactions each, 1.76–2.18 mutations/s over the whole observation including maintenance and reader expiry. Write start through observed re-verification took 115–196 ms per transaction. Summing these windows gives 8.92–13.82 mutations/s. These rates include source feedback and SQL. They do not predict sustained throughput outside the four-transaction envelope.

| Automatic measurement | Observed range |
| --- | --- |
| Admission through initial verified backfill | 23–89 ms |
| Admission through final verification, then through active reply | 142–475 ms and 199–571 ms respectively |
| Serialized activation request to reply | 8.17–15.75 ms |
| First new rows check after reply including SQL and any pin end | 18–95 ms |
| Unrelated reads, 225 samples | Run means 2.54–2.82 ms, maximum 3.052 ms |
| Worker CPU and child RSS high water per run | 0.801–0.918 CPU seconds and 52,674,560–53,886,976 bytes |
| Charged worker startup work by configuration | 10,421,713 and 12,843,426 units of 100 million |
| Worker wire traffic per run | 765–826 requests and 1,327,907–1,429,569 request plus response bytes |
| Peak physical inventory per run | 25–26 objects, 22,227–25,387 bytes |
| Maintenance call including sampling | 20–181 ms |

At the last reader sample in every repetition the cumulative counters showed 137 state rows read and 141 rows copied for two groups, 354 and 358 for five results. The [static work bound](../../crates/rock-cli/src/native/state/lifecycle.rs) for eight backfill turns, four replay turns and two verifications is 96,215,040 units. Startup work is measured separately.

Readers ran sequentially in 90 sampling rounds spanning source updates and activation. These samples and the activation round trip cannot establish continuous availability. The interruption flag is a fixture label. One active plan, one private candidate, one copied reader, the start image and up to four complete transactions coexist under the [fixed reservation](../../docs/reference/native.md#experimental-ms-120-online-view). The reader holds its own bounded rows. Storage becomes collectible independently of the copy. RSS includes child high water and differs from the evaluator's 32 MiB charge. Across all 67 fixtures the separate maxima were 256 objects, 73,079 bytes and 3,432 budgeted requests. The fixture budget includes operations outside the measured worker wire totals.

At cycles 2, 4 and 6 settled object counts were 8/9/11, 8/9/17, 8/9/13 for two groups and 7/8/17, 7/8/15, 7/8/15 for five results. Every sample showed previous WAL removal and 5,676–16,548 live bytes. Counts grew within the predeclared strict 18-object and 3.25 MiB settlement ceilings. Six generations demonstrate repeated collection with finite headroom. Long-run equilibrium remains unmeasured.

W5 cancellation took 5.59 and 6.34 ms, drop 9.99 and 9.54 ms respectively. Cold inspection including drain took 271 and 273 ms. The first update followed at 2.81 and 2.95 s from inspection start including exclusive Low drain, age wait and restart. Reclamation recovered after 18 failed delete attempts per configuration and settled at eight objects (4,690 and 5,523 bytes). At ordinary exhaustion both cases reached 256 objects with 167 failed deletes. Relief released 167 before resumption. Pressure-family times from cold inspection through continuation ranged from 1.42 to 2.95 s. Protected successor admission, exact limits and refusal rely also on deterministic [ledger tests](../../crates/rock-cli/src/native/recovery_budget.rs).

## Earlier runs

The other numbered directories preserve 129 earlier traces on their own pins. Three are incomplete. In [06](06/) one GET failed during worker loss, [08](08/) missed the collection cutoff and [09](09/) timed out waiting for quiet suspension. Keep those failures and all stopped campaigns separate from campaign 17. [#737](https://github.com/trickle-labs/rockstream2/issues/737) records earlier stops, reconciliation, timing fixes, the four-L0 limit, deterministic recovery corrections and independent reviews. No results here qualify changed-query deployment, logical rollback, indefinite history, arbitrary interruption counts, cloud operation or production release.
