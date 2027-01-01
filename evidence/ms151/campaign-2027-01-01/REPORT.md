# MS-151 reduced campaign report — 2027-01-01

## Disposition

The separately authorized reduced campaign completed on the exact reviewed PR #920 candidate `2e90e5be78b61fbd02ac8856e67949b86ece506f`. The standalone A/B pilot passed its gate. The comparator then completed exactly three independently initialized confirmation pairs in AB, BA, AB order. All four A/B pairs passed their run gates; no fairness control, retry, replacement, calibration, warm-up, or extra arm ran. The campaign allowance is consumed. MS-151 remains formally unaccepted until the maintainer decision in [#863](https://github.com/trickle-labs/rockstream2/issues/863).

**Recommendation:** request formal acceptance for the revised, reduced MS-151 evidence scope. The pilot and all three confirmation pairs passed; the retained record supports this bounded workload and exact candidate, with the source-attested A oracle limitation, late pilot-digest comment, unresolved historical failures, unmatched service boundaries, and other limits below visible for the maintainer's decision. This is not a general performance or economic advantage claim, product qualification, or evidence for SlateDB 0.19.0.

The historical seed-only timeout and 2026-12-29 Arm B initialization failure remain unexplained. The successful 2027 runs do not explain them. In particular, exit `-9` alone did not identify the cause of the historical termination.

## Candidate and host identity

The run used the frozen SlateDB 0.18.1 dependency pin, PostgreSQL 18.7, the pinned Silo image and the verified local Docker daemon.

| Identity | Value |
| --- | --- |
| Source revision | `2e90e5be78b61fbd02ac8856e67949b86ece506f` |
| `replacement.source_pin` tree SHA-256 | `757663272d7b7d4cec0d9c1b57e12bdd0ae96dfafd4f39781b44d30accbf7dad` |
| CLI SHA-256 | `74f6c66f1b025f94e6865647f941ad7d3b8d097b06d5af7351fe86da56d7dcb3` |
| Cargo.lock SHA-256 | `693bb213b02f48afdc8568806bf4379492190c5e0c6bb70d956c8ca17f32a8f3` |
| Rust/Cargo | 1.100.1 |
| SlateDB | 0.18.1 |
| PostgreSQL | 18.7 (`server_version_num=180007`) |
| Silo image | `pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329` |
| Docker daemon | `5cfbcc23-d323-498f-a0bd-d841b48ff27a`, Docker Desktop 29.10.1 |
| Clock | monotonic `mach_absolute_time()`, 41.7 ns reported resolution |
| Build record SHA-256 | `930ff4769c0ce562a5032d33493c0696f8294e5853df915c5a9a9600176fc443` |

Current main advanced after PR #920 to `3bf276ad345857bc838290836bcf734e7a4167c6` and now pins SlateDB 0.19.0. The 2027 campaign used the separate, reviewed 0.18.1 tree; it provides no result for current main's 0.19.0 dependency. The older 0.18.1 source revision `13e3cee3ec56c164047f853661ee8c764e6f6b25` predates v2 cadence and confirmation gates and was not used.

The output root was private (mode 0700) and outside the checkout. Before confirmation, the source, binary, lock, pilot manifest, campaign and both pilot logs were rechecked against their hashes; the confirmation directory was absent. The exact Docker daemon and Silo image were rechecked, the scoped fixture inventory was empty and the shared lock had no holder. Host load was 1.38 / 1.50 / 1.65 on 10 CPUs, with no competing campaign or build process.

## Scope and correctness

Each arm used the original small Sales fixture, the seed and four frozen source transactions, one complete Sales read at the seed cut and at each of the four transaction cuts, and the existing two-second ACK-to-first-display deadline. Across the pilot and confirmations this was eight arms, 32 post-seed source transactions and 40 complete Sales reads. No read demand or workload changed between arms.

All 40 displayed Sales bags matched the frozen expected rows:

| Cut | Expected Sales rows |
| --- | --- |
| Seed | `North / 1 / 1000` |
| Transaction 1 | `West / 2 / 3000` |
| Transaction 2 | `West / 2 / 2850` |
| Transaction 3 | `West / 1 / 1850` |
| Transaction 4 | `West / 2 / 2350` |

Every arm recorded four correct transactions, five complete reads, five logical changes and zero remaining PostgreSQL replication slots. Every B confirmation retained five independent PostgreSQL oracle states; each B read bag matched its corresponding oracle state for all five configured results. A's trace retains oracle timing and query-set counts but does not persist the PostgreSQL rowsets. The pinned harness compared each A display with live `row_values(sql)` and the frozen expected rows, and the completed attempt shows those assertions returned. This is source-attested A oracle evidence rather than retained row-level A oracle output.

The positive exact-cut check passed, and the partial, stale and wrong-cents negative controls were rejected. Each pair used fresh fixtures; all pair gates report matching setup index definitions and query plans. B's completion records show no in-flight Silo operations, transport failures or failed deletes; every B slot count is zero and its worker is absent after drain.

## Prospective cadence and display timing

All runs used `ms151-absolute-grid-v2`, with immutable targets `T_k = t_seed_ACK + k × 4 seconds`, signed offsets `O_k = a_k − T_k`, `L = 100,000,000 ns` and `C = 50,000,000 ns`. No target was shifted after an actual offer. Every offer was on or after its target, within L, and after the previous independent oracle completed. The actual target, offer, spacing, transaction begin, ACK, display and oracle times are retained separately in the traces.

For the three confirmation pairs only, actual offer spacing ranged from **3.992229333 s to 4.010136750 s**. Signed offer offsets ranged from **0.285 ms to 10.137 ms**. Corresponding A/B offset differences ranged from **0.049 ms to 9.852 ms**. The largest offset and paired difference were below their approved limits. All 12 corresponding confirmation-step comparisons passed; the pilot is excluded from these confirmation statistics.

| Confirmation pair | Order | A offsets (ms), steps 1–4 | B offsets (ms), steps 1–4 | Paired absolute differences (ms), steps 1–4 |
| --- | --- | --- | --- | --- |
| rep1 | AB | 10.039, 9.204, 7.166, 10.032 | 0.424, 1.137, 2.112, 7.979 | 9.616, 8.067, 5.054, 2.053 |
| rep2 | BA | 10.137, 4.316, 10.095, 3.684 | 0.285, 8.041, 10.046, 2.843 | 9.852, 3.725, 0.049, 0.840 |
| rep3 | AB | 9.415, 10.056, 10.102, 7.264 | 10.058, 2.288, 1.773, 5.979 | 0.643, 7.769, 8.329, 1.285 |

The first-display deadline passed for every seed and transaction read. For the confirmation pairs, seed ACK-to-first-display latency was **533.017 ms median** for A (516.518–555.830 ms) and **832.774 ms median** for B (826.047–881.875 ms). Across the 12 corresponding post-seed transactions, commit-ACK-to-first-display latency was **21.577 ms median** for A (18.897–28.059 ms) and **37.393 ms median** for B (31.211–122.375 ms). The paired B-minus-A transaction display difference had a **14.961 ms median** (4.913–96.821 ms). These describe this one small fixture and read demand; they do not establish a general performance advantage.

The separate pilot also passed both-arm deadlines: seed ACK-to-first-display was 515.037 ms for A and 1.724 s for B. Pilot offer offsets ranged from 4.502 ms to 10.101 ms, with a maximum paired difference of 1.413 ms. Pilot measurements are not included in the confirmation statistics above.

## Resource and service-boundary observations

Setup phases remain unmatched and are not compared as equivalent work. For the confirmations, A's direct PostgreSQL fixture/seed phase was 0.8486–0.8774 s (median 0.8567 s), with its plan/index setup snapshot separately 0.4458–0.4795 s (median 0.4607 s). B's PostgreSQL plus Silo/SlateDB fixture, seed, snapshot and subscription preparation through launch was 2.9336–3.0667 s (median 3.0015 s). These values are reported separately; they are not summed or treated as equivalent.

Each isolated PostgreSQL fixture retained `pg_stat_wal`, `pg_stat_database`, all 79 `pg_stat_io` rows, database/WAL/data-directory sizes, indexes and plans. From the after-seed snapshot through the final snapshot, each confirmation A run recorded 810 WAL bytes / 12 WAL records and each B run 860 WAL bytes / 13 records, with zero full-page images. Aggregated `pg_stat_io` row deltas were 55,520 read bytes / 40,960 write bytes for A and 93,264 read bytes / 40,960 write bytes for B. The aggregate combines the recorded backend/object/context rows and is not an OS physical-I/O measurement. Database size stayed 8,173,247 bytes; the WAL directory was 16,777,216 bytes. PostgreSQL transaction and block counters include fixture application, display and independent verification work; they are not isolated per-query costs.

The exact-PID worker `ps` samples were retained. In the confirmations, sampled worker RSS ranged from 7,168–7,248 KiB for A's direct client and 34,352–35,504 KiB for B's worker. PostgreSQL process-tree RSS is a sampled sum of concurrently observed process RSS, not a high-water counter; the largest such sample was 55,072 KiB for A and 69,328 KiB for B. Exact per-worker CPU totals and worker RSS high-water values are explicitly unavailable. Supervisor `RUSAGE_SELF` CPU and RSS-high-water snapshots are cumulative for the supervisor and include harness, setup, oracle/observer and idle work; their raw values remain in the traces and are not represented as worker or isolated arm measurements. `RUSAGE_CHILDREN` CPU and RSS high-water are likewise cumulative since the supervisor started and include unrelated reaped children. Neither counter is assigned to an arm or subtracted.

B's fixture-attributed Silo cgroup and proxy counters were:

| Pair | Silo cgroup CPU (usage_usec) | Silo memory peak (bytes) | Proxy requests | Request / response bytes | Peak objects / bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| rep1 | 3,684,350 | 393,240,576 | 1,616 | 913,272 / 1,537,003 | 14 / 21,222 |
| rep2 | 3,467,037 | 273,854,464 | 1,614 | 912,087 / 1,535,877 | 14 / 21,196 |
| rep3 | 3,608,038 | 276,189,184 | 1,618 | 914,354 / 1,538,616 | 14 / 21,203 |

The object inventory was still 14 objects (about 20.5 KiB) after drain and slot drop inside each disposable fixture; the corresponding container and network were then removed and `cleanup_verified` was recorded. Silo cgroup counters include fixture startup and application work and are kept separate from PostgreSQL and worker samples.

For confirmations, idle windows were 5.001–5.010 s. A cleanup was 0.2016–0.2216 s; B drain was 0.0828–0.0862 s and B cleanup was 0.8213–0.8407 s. All attempt summaries report complete; no timeout, watchdog, resource refusal, unresolved mutation or operator intervention was recorded. Fresh post-run read-only inventory under the exact fixture label found zero containers and zero networks; the shared fixture lock had no holder.

The counters are observations for this bounded workload, not a provider bill. No provider prices, per-request isolated costs, throughput/SLO, P99, extrapolation, break-even or equal-guarantee total-cost conclusion is claimed. The operating-system cache state remains unknown. PostgreSQL executable paths, versions and hashes are in the manifests; Homebrew package provenance was not independently established. Application and independent oracle resource samples overlap, so observer work was not subtracted.

## Cleanup, custody and safety

The original `/private/tmp/ms140-key-05r5koc1` directory was not opened, listed, statted, hashed, renamed, permission-changed, reused or removed. New per-fixture nonsecret identity metadata needed by guarded cleanup remains in the retained campaign traces. Silo resources created for these attempts were reconciled using the pinned daemon, label and existing ownership guards; the final scoped inventories were empty. No cleanup safeguard was weakened.

## Procedure, review and remaining decision

The pilot digest was supplied to the confirmation command and is present as `pilot_campaign_sha256` in the confirmation campaign. I posted the digest to #863 after the confirmation run rather than before it as the handoff requested; the ordering deviation is recorded in [#863 comment 8272775060](https://github.com/trickle-labs/rockstream2/issues/863#issuecomment-8272775060). The confirmation bundle remains cryptographically bound to the exact pilot digest; this reporting correction does not change the execution history.

Fresh-context review of the pilot passed the pilot gate and confirmed that the existing authorization permits only the three confirmation pairs. Fresh-context reviewer `review_ms151_pr919` then reviewed the confirmation artifacts against the authorization and #920 candidate. The review found no mismatch in visible arm order, displayed results, deadlines, cadence bounds, paired offsets or retained-attempt counts; it passed within the retained artifact scope. It also records that A's second-connection oracle rowsets were not retained, B traces contain legacy plain-text helper records, the build record/binary were not independently recomputed from this artifact bundle, and artifacts cannot prove that no unrecorded attempt exists outside the retained root. These limits remain explicit above and in the PR review record. The detailed report itself still receives exact-diff independent review through the focused documentation PR.

PR #920's exact candidate checks and its post-merge checks on integration commit `2e90e5be78b61fbd02ac8856e67949b86ece506f` passed. Current main is `3bf276ad345857bc838290836bcf734e7a4167c6`; its proofs and audit checks passed. The applicable current-main Fast result and this report PR's exact-candidate checks are reconciled in the PR and #863 before the formal acceptance request; queued or missing is not passed.

The next decision is a maintainer's formal accept / reject / return-for-more-evidence decision on MS-151 in #863. No extra live run is requested or authorized by this report. MS-152 remains conditional on formal acceptance, decision-grade evidence and a separate commission; MS-200 remains paused.

## Artifact digests

These published files are exact copies of the private originals. Raw hashes bind the manifests and per-arm logs to each campaign record. The B traces contain three expected legacy plain-text fixture records among JSON events; this mixed-format trace is retained byte-for-byte.

| Bundle | File | SHA-256 |
| --- | --- | --- |
| Pilot | `pilot/campaign.json` | `47324c09ab603f0852a50876584b0f284ddfaf0da5ef031998cc2fc67c745d9f` |
| Pilot | `pilot/manifest.json` | `5e7f5200de3a814dfb40bdd88244e15fc9559fa6b07bc6dc263cbfff87f0c68e` |
| Pilot | `pilot/pilot-small-1-A.jsonl` | `14071c38be12df5fd920ffae9f88e004c9b5a3416048fa1f232edb64c8add5dd` |
| Pilot | `pilot/pilot-small-1-B.jsonl` | `c74bebe04a309c137041cfc9b00817738c4b7707ad985bdef1c7d5ee4e5afb8d` |
| Confirmation | `confirmation/campaign.json` | `05929ffde628ab51dc1a83c6442c20dfc6b33856a265562b0c1b7e86f6c2cfae` |
| Confirmation | `confirmation/manifest.json` | `cb72722e31749075a2946abf286e0dff19fc794d0e695c87b0d05e0ef93acfbc` |
| Confirmation | `confirmation/small-1read-rep1-A.jsonl` | `411fd14969339a8d4d748124d8d27b9a614e4ff0d9cb2be45a09bb91e90e738a` |
| Confirmation | `confirmation/small-1read-rep1-B.jsonl` | `8b0c7868a4339dce4e2d0671b6c72f028c0424b5374fb2483260f702487060ec` |
| Confirmation | `confirmation/small-1read-rep2-A.jsonl` | `7c419abfcdb4a84ea1af1d50f4adcfbe8d7897a75ed4be65993581a1dd66df88` |
| Confirmation | `confirmation/small-1read-rep2-B.jsonl` | `c7ac9673ecacedf310bd5d95f61388f5e176ac60936561801d21932a465017a2` |
| Confirmation | `confirmation/small-1read-rep3-A.jsonl` | `d0a6be058429c8cc23bbdeb628ed3763b533191cd0f7c3fd3f993bfea30c9f79` |
| Confirmation | `confirmation/small-1read-rep3-B.jsonl` | `7d7413ac40ebb66f596399fcabf41d2eb8aa21999a69bdf250c47768a59f339c` |
