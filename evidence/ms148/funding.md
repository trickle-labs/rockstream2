# MS-148 recovery work by route

The following is the historical calculation. For the supervised campaign use
the [revised accounting](../../docs/planning/ms148.md#funding-and-enforcement).
[Physical admission](../../crates/rock-cli/src/native/recovery_budget.rs)
checks the proposed grant on a copy before replenishment. It protects
installed and pending successor floors, and consumes actual attempts under
the ledger lock. [Boundary tests](../../crates/rock-cli/src/native/online/tests/ms148.rs)
exercise version and sequence headroom separately. The new budgets do not
change the measurements below.

**Completion remains unproved.** The [pre-mutation checks](prefix.md#command-funding-before-mutation)
protect the command allocation, retry floor and listed continuation debits.
There is no complete work price for all storage, validation and disposition
events below. A positive difference is the maximum that the *sum* of all
uncovered work could cost on that envelope. It gives no credit for a further
grant or for a second command.

This calculation applies to nonfresh MS-147 on the pinned writer under exclusive
custody and settled predecessor I/O. Preserve [ADR 0024](../../docs/adr/0024-object-native-commit.md),
the [historical probes](recovery.md#prices-and-correspondence) and the
[physical limits](../../docs/planning/ms147.md). Fresh creation, replacement
(which is disabled for keyed state) and post-READY service do not supply work
to recovery. Run `python3 -B -m unittest discover -s evidence/ms148` from
the root. The [integer checks](test_recovery.py) are independent of Rust
counters. They test the equations and conditional assumptions below.

## Inherited Running at full L0

[Stock open](../../crates/rock-cli/src/native/db.rs) and its
[wait and identity check](../../crates/rock-cli/src/native/db/inherited.rs)
charge the following additions to the historical tables on this page.
The initial inventory still requires exactly F at the allocation check.
For nonfresh MS-147 stock including inspection, prepay 768 × 1,024 =
786,432 after that check and before listing. This covers a move of each
already parsed ObjectMeta into preallocated storage, capacity checks and
release. No extra payload copy or verifier pass. Drain, fresh and earlier
formats have no new debit.

Only after successful stock admission and verification, require a full L0
(at least four) and the single active online job in Running with a worker.
A missing worker is immediately reclaimable in SlateDB 0.18.1
(`src/compactor.rs`, `reclaim_stale_workers`). A Scheduled job has no
heartbeat wait. Use the current writer settings and the same DefaultSystemClock
passed to the DB and embedded compactor. Check supervised time, then sleep
only to heartbeat + 8,000 + 1 ms if still in the future. Check arithmetic
and reject a delay outside the open stage. Small inter-worker UTC offsets
affect the residual. A positive residual requires another 15,990,784 units
before sleeping, with 425,588,092 still available for the single restore.
After sleeping, compare one fresh whole inventory against the initial one,
then recheck supervised time and strict expiry before the builder can claim
an epoch. Only the existing 12 s open and 20 s overall startup deadlines apply.
The wait must fit the residual open time. Recheck elapsed time after the
LIST before entering the builder. This guards a late wake under cooperative
timeouts. It cannot guarantee timely remote selection. With 8,001 ms spent
waiting, even a 5,200 ms stall in the builder itself would miss the open
deadline. The delayed GET regression stalls in the subsequent activation.
A changed identity, duplicate, missing entry, refused page or uncertain clock
stops before builder mutation. Earlier refusal and cleanup branches never wait.

### Comparison and dispatch

The added 16,777,216 total includes the first 786,432. On the 64-bit fixture,
for n = 768, charge the following conservative comparison envelope.

| Dimension | Work units |
| --- | ---: |
| Capture, control and release, 1,024n | 786,432 |
| Binary insertion and lookup, 2 × 11 × 128n key bytes | 2,162,688 |
| Worst descending insertion, 8 × n(n−1)/2 reference bytes | 2,356,224 |
| Full identity equality including keys, four visits per retained byte up to 2 MiB | 8,388,608 |
| Subtotal | 13,693,952 |
| Remaining allowance including index storage, bitmap, time checks and first failing extra item | 3,083,264 |

Only one sorted index of at most n references and n seen flags accompany
the n retained entries. Binary search uses at most eleven comparisons per
key. Equality compares path, size, modification time, ETag and version.
Each retained identity can match at most once. An unknown or duplicate
entry fails before full equality. A different length can reject immediately.
[The transport](../../crates/rock-cli/src/native/recovery_dispatch.rs)
charges each LIST page and attempt, including failures, from the existing
post-admission control pool of 1,024 calls shared with GC. No new PUT grant,
timer restart or control refresh. The comparison price leaves HTTP, XML
and general provider costs among the remaining route obligations below.

The first capture retains at most 2 MiB of key bytes plus ETag and version
allocation capacities across all pages. An incomplete capture matters only
on the positive wait branch. The pinned object_store 0.14.3 S3 LIST parser
in `src/client/s3.rs` uses Path::parse (a fresh string from the stripped
key), an optional ETag and no version. Validated MS-147 installation names
use at most 63 bytes. The longest suffix is the compactions directory,
20 digits and extension. The resulting 117-byte key fits the 128-byte
comparison width. Even allowing 2,048 allocated tag bytes per entry gives
768 × (128 + 2,048) = 1,671,168 bytes independent of pagination. As a
check, a disposable instance of the [pinned Silo](../../probes/g0-2/silo_smoke.py)
served 768 single PUT objects with a 63-byte installation and consecutive
compactions names in one 236,840-byte ListObjectsV2 response, untruncated,
with 117-byte keys and 34-byte quoted ETags (115,968 identity bytes).
This is scoped fixture evidence. Variable provider metadata beyond the
enforced cap or silent same-identity replacement is outside this argument.
Exclusion and settled predecessor I/O are still required.

### Effect on the work envelope

With the wider stock P, common + P + full addition = 764,857,102 +
563,523,425 + 16,777,216 = 1,345,157,743. The 1,789,226,154 construction
allowance has 444,068,411 left. Both charges fit even this uncorrelated
canonical envelope. Subtract 786,432 for stock without sleep or 16,777,216
for stock with sleep from each historical maximum X below. For 64 heads
this gives 360,101,329 or 344,110,545 respectively, and 384,405,077 or
368,414,293 after the tighter calculation. Drain is unchanged. This
comparison does not establish complete recovery funding.

The [production-path regression](../../crates/rock-cli/src/native/online/tests/ms148_recovery.rs)
captures a real Running mixed job on four L0s and one sorted run under
the unchanged tracker. With a 5,200 ms GET after restore the earlier
activation reached its deadline at 12,001 ms. A corrected run opened at
7,966 ms and activated by 13,238 ms of virtual time. The test checks the
owner, pin, next update and ordinary close, cancellation before expiry,
and a same-size same-path replacement during the wait. The unit tests
include exact and one-short work and control funding and full reverse-order
inventory. Run `cargo test --locked --offline -p rock-cli --bin rockstream --features test-publication-gate`.
The in-memory adapter models a single LIST page. It cannot qualify live I/O,
process termination, controller custody or the aggregate service deadline.

## One command

[Startup](../../crates/rock-cli/src/native/mod.rs) prepays the first five lines.
[Open and drain](../../crates/rock-cli/src/native/db.rs) charge initialization
before `prepare`. The [meter](../../crates/rock-cli/src/native/counters.rs)
requires exactly the fixed subtotal F before opening the first inventory.
One 2,000,000,000 command less 210,773,846 unavailable leaves 1,789,226,154
including cleanup. Neither a dispatch refusal nor a physical pool refresh
restarts this work budget.

| Charge | Maximum units | Basis and multiplicity |
| --- | ---: | --- |
| [Lifecycle](../../crates/rock-cli/src/native/state/lifecycle.rs) | 286,531,584 | One progress reservation, 36 × 2,048 edits and twice 128 edits plus 1,024 × 32 per verification. Edit price 3,872 |
| Activation maps | 26,438,016 | Once, 1,056 × 44 × (16 × 32 + 48 + 9) |
| Head allowances | 688,128 | Seven × 96 KiB |
| Protected logical cleanup | 22,610,918 | Once via `ms147_cleanup_work`, 1,024 B tombstones, one restore head and one 80-byte owner. Retained on all branches |
| [Delivery](../../crates/rock-cli/src/native/subscription.rs) | 3,000,000 | One turn even for drain |
| Initialization | 364 | Both engines together |
| **F** | **339,269,010** | Leaves 1,449,957,144 for actual subsequent debits |
| [Live rows](../../crates/rock-cli/src/native/state.rs) | 27,864,636 | Once after the head. 1,024 current + 1,024 snapshot + 32 paired + 32 Sales + catalog + owner, each 5 × 1,057 + 65 × 121. Add 65,536 for direct receipt even in the CDC envelope |
| [Kernel replay and reads](prefix.md#hydration) | 397,723,456 | Two streams, each 167,070,528 + 32 × 964,125 + 939,200. One-row calls on canonical capacities, pinned layout, at most 32 orders |
| **Common including F** | **764,857,102** | One restore even on drain |

Use F alone before selection. Add P for a completed first verification. Add
live rows and kernels if a builder restores. Only a closed successful drain
requires the second selected pass Q. Interrupted commands retain their full
authorization cost and any issued debt. A restart needs a new admitted command
under the [supervision contract](supervision.md#proposed-contract-for-review).
The protected remainder cannot fund a restart even at F. A failure may still
need cleanup and settlement. The common sum covers successful canonical debits.
For malformed images there is no inference from writer-side dimensions. In
particular a non-seed order count check can follow hydration.

## Verification and survivor correlations

Use [the record and head equations](recovery.md#prices-and-correspondence)
in [the verifier](../../crates/rock-cli/src/native/recovery_tail.rs).
Let V(k,n) be version-entry work at n prior non-owner rows, and
R(k,v,n) = 8k + 5v + V(k,n). Set N = 8,192, b = 98,304. For each selected
pass use h = 9 heads and o = 17 owners under the [retention argument](prefix.md#surviving-versions).
The four stock or eight drain L0s and one run are counted independently
on P and Q, including WAL-disabled promotion. Keep w = 64 possible physical
WAL heads on P and zero on Q. The file count f includes fences and owner-only
WAL files. These physical file and occupancy limits are distinct.

| Debit in P or Q | P stock, f = 66 | P drain, f = 68 | Q drain, f = 0 |
| --- | ---: | ---: | ---: |
| Selected heads | 44,905,842 | 44,905,842 | 44,905,842 |
| WAL heads | 302,187,136 | 302,187,136 | 0 |
| Remaining non-owner positions | 118,737,268 | 118,737,268 | 119,399,704 |
| Exact first overlap | 9,842,610 | 9,842,610 | 0 |
| Owners | 251,941 | 255,833 | 123,505 |
| Physical seeds | 2,908,160 | 2,908,160 | 1,454,080 |
| Fetch | 50,331,648 | 50,331,648 | 50,331,648 |
| **Correlated total** | **529,164,605** | **529,168,497** | **216,214,779** |
| Wider 33-byte key and 1,024-byte value together | 563,523,425 | 563,527,317 | 248,265,744 |

* `charge_record` and `selected` pay each selected head
  29b + 1,869,532 + V(5,N−1) + 32(N+o), WAL at n = 0 without the last
  term. Two 4× preflights, 5× delivery and 12× decode leave 4× bytes for
  `head_match_work`. Each adjacency charges twice both lengths, including
  the join. No head belongs to more than two adjacencies. Every physical
  head requires count, parse, canonical equality, seal, revision, boundary,
  lifecycle and delivery checks. Covered byte prices alone do not establish
  the cost of all implicit nested calls. Physical sequence one adds 1,454,080
  at most once selected and once in the suffix.
* `Versions::observe` and suffix subtraction share N. Heads replace data
  slots. Assign remaining rows the deepest positions h + max(0,w−1)
  through N−1. WAL data uses n = 0 in production. The first identical WAL
  batch is classified and checked before skipping it. Pay another 1,185
  data rows at n = 0 on P only. A second overlap fails. Pay o × R(5,116,N)
  + f × R(5,116,0) regardless of whether files could also contain heads.
  `fetch` charges actual bytes once per fetched object against one 48 MiB
  allowance shared by selected and suffix on P. Q has its own allowance.
* All non-owner data other than Sales has key length at most 18. The
  [writer](../../crates/rock-cli/src/native/state.rs) requires a positive
  i64 count and writes compact JSON with a quoted decimal i128 coefficient.
  A Sales key can reach 33 bytes, but its value needs at most 19 + 40 + 5
  = 64 bytes. At every eligible position the extra key cost is at most
  15 × (129 + 11 × 13) = 4,080, below the 4,800 saved on value bytes.
  R(18,1024,n) therefore bounds all canonical data including tombstones.
  The length guards alone would allow R(33,1024,n). Production still
  charges actual widths and the pre-mutation check uses the wider Q.

### Conditional WAL envelope

A smaller estimate is useful for identifying which work to measure. Let D
be the durable last L0 sequence, L its writer-local counterpart and T the
last issued sequence, including any interrupted append. After confirmed
owner activation, each ordinary, delivery, Drop or Build entry requires
[T−L at most three](../../crates/rock-cli/src/native/subscription.rs).
A [Build](../../crates/rock-cli/src/native/online.rs) can add one, four
tails and one terminal, including inline cancellation on a fifth change.
This bounds T−L by nine even ignoring its forced checkpoint. No further
head before a barrier or after failed publication. A loss requires a
confirmed owner before service or recovery cancellation. Fences and owners
do not add heads. Drain appends no WAL.

SlateDB 0.18.1 `memtable_flusher/manifest_writer.rs` applies one ready batch,
awaits publication and then advances durable state. Multiple tables in that
batch can use at most the prior nine positions. Conflict refresh must preserve
writer fields and failure must terminate that advancement. If no unconfirmed
advances pipeline, L−D ≤ 9 and T−D ≤ 18. A first physical overlap adds one.
The finite check explores 395 states including partial advances, interruption
and restoration of a pending build. Allowing a second advance reaches gaps
10 and 9, violating the estimate. A test of these abstract transitions cannot
establish all historical writer schedules. No admission depends on 19.

## Work with no separate full debit

Apply the following sensitivities *in addition* to the correlated table. These
values show the consequences of the assumed operations. Any omitted work or
underpriced operation increases the residual obligation X.

| Site | Candidate maximum | Dependencies |
| --- | ---: | --- |
| `recovery_tail::capture` | 21,436,140 | Drain once, 2,114 × (44×33 + 4×12×48 + 3×12×24 + 5 + 5×1,057) + 5×(b−1,024). Includes head instead of owner |
| `Versions::observe` and `compare` | 33,324,032 | Q only, N × (2×44×33 + 1,057) + 9×(b−1,024) for expected lookup, equality and membership |
| `selected` snapshot metadata | 45,010,808 | Each selected pass, N × (3×55×8 + 5×12×48 + 4×12×24 + 6 + 17×8) + 9×55×8 for B operations, owner membership and head probes |
| Lifecycle depth | 82,862,080 | Once, (36×2,048 + 2×128) × (11×32 + 12×64) for a fourth tree level at every reserved edit |
| Live seed verification | 1,454,080 | Once for source sequence one, including a later control head |
| Cleanup owner adjustment | 180 | 5 × (116−80) additional bytes, no second cleanup |
| Live head | 4,989,538 | One selected-head proxy. The explicit restore head debit requires a replacement request |

The first four lines cost 227,643,868 on drain. Using the wider P and Q gives
−15,067,877. Correcting only the Sales correlation leaves 51,341,908. The last
three lines then consume 6,443,798.

| Maximum X after these sensitivities | Writable or inspection | Drain |
| --- | ---: | ---: |
| 64 physical WAL heads | 360,887,761 | 44,898,110 |
| Conditional 19 | 572,883,458 | 256,893,807 |

### Repetition inside restore

`restore_mode_ms146` decodes and seals the live head, checks lifecycle on
decode and on entry to `restore_view`, overlays the receipt or recomputes
seed evidence, binds, verifies both kernels and validates delivery output.
With a pending snapshot, `restore_ms146_snapshot` and `check_live` each
run `replay_with_limit` over up to 1,024 references, four × 32 removals and
insertions and an ordered comparison. This can coincide with one active
reconstruction of up to 32 chunks and one independent active verification.
Obsolete selected heads check coverage from counts, without rebuilding an
active application per head.

[Indexed construction](../../crates/rock-cli/src/native/view.rs) inserts
images. The Anti and NOT IN traversal stages all orders in chunk one, so an
empty or NULL flag change cannot expand an existing full customer population
during that copy. For each chunk price staging, occupancy, undo, possible
rollback, both endpoints and [application output](../../crates/rock-cli/src/native/view/application.rs).
Allow 32 order visits per endpoint per chunk and both old and new regional
edits. Count clones of up to 32 results and 32 totals per chunk. Independent
verification reconstructs the index and may probe all 1,024 images. The edit
count alone cannot establish coverage of sorts, scans, moves, numeric
conversion, drop and failure unwind. A later `run_step` also repeats
`check_live`. A NULL change over 1,023 existing customers can then touch the
whole set. Those service turns must be priced separately.

There is a stronger repetition bound for the ten indexed applications
during cold restore. In forward order only the last two chunks can include
orders. All earlier chunks have empty order buckets. In reverse order all
orders occur in the first chunk and each customer occurs once thereafter.
Each order can therefore be traversed in at most two chunks per endpoint.
With 32 orders this gives v = 128 indexed order visits across both endpoints.
For RegionalAvg each visit may produce an old and new value. Verification
adds at most 32 more, giving 288 calls to `postgres_numeric_average`.
A sum of 32 NUMERIC(18,2) coefficients has at most 20 digits, count is at
most 32, leading quotient weight at least −2 and decimal scale at most 24.
The scaled numerator uses at most 42 digits.

| Candidate discrete operations | Upper count | Derivation |
| --- | ---: | --- |
| Two pending replays | 2,560 | Twice 1,024 references and 4×32 edits of each sign |
| Staging | 9,248 | Per row changed key, two occupancy checks, staging, undo lookup and four image edits including rollback. Plus 32 for global expansion |
| Indexed staging | 576 | 18 per order for probes, staging and two apply/rollback pairs including empty bucket removal |
| Endpoint probes | 4,608 | Two endpoints × (two probes per 1,056 affected keys plus four flag or scalar accesses per chunk) + v |
| Regional operations | 256 | Two map operations per visited order |
| Emissions | 2,432 | One per affected key per endpoint + 2v + one scalar per endpoint per chunk |
| Application clones | 2,048 | 32 pairs of 32-row and 32-total copies |
| Verification | 3,265 | 64 index edits, 1,024 mapped rows, 1,024 customer and 64 additional probes or totals, 1,024 emissions plus 64 additional order and regional outputs and a flag |
| **Total** | **24,993** | At a nominal four-level 4,992 per operation, 124,765,056 |

This leaves room to investigate the uncovered operations within the original
286,531,584 lifecycle prepayment. It does not prove each action costs 4,992.
Retain the entire depth surcharge until the omitted work and action prices
are independently bounded.

### Repeated local index reads

`selected` fetches to an immutable in-memory store without a reader cache.
In SlateDB 0.18.1 `sst_reader.rs`, both `index` and every `read_block` call
`read_index`. Through `tablestore.rs` and `format/sst.rs` this can visit
(1 + bᵢ) × zᵢ bytes per table of bᵢ blocks and zᵢ index bytes in *each*
selected pass. One network fetch cannot establish a single local decode.

For uncompressed, unaligned 4,096-byte V2 blocks, a compact C image needs
at most 11 + 20 + 6 × 32 = 223 bytes including escapes. O and P have at most
three i64 fields. B stores the C or O encoding. Sales and owner are smaller
even with keys. Allow 18 key and 23 framing bytes on C and B, including
sequence, creation time, flags, lengths and restart offset. Then 15 × 264 + 2
fits. Except for a head or the seed catalog, a nonfinal block must take
at least 15 such rows. Each exception can disrupt its own and the preceding
block. For at most 768 tables, E = Σ(bᵢ−1) ≤ floor(8,209/15) + 2×10 = 567,
and Σbᵢ² ≤ E² + 2E + 768. This uses the pinned `db/builder.rs`,
`sst_builder.rs`, `format/block_v2.rs` and `format/row_codec_v2.rs`.

Allow 40 bytes per padded index key, 32 for fields, header and alignment,
12 for vtable and 4 for vector offset, rounded to 96. With 64 more for root,
vector, padding and checksum, zᵢ ≤ 96bᵢ + 64. This gives 177,312 initial
and 31,130,976 repeated byte visits per pass. Validate the codec assumptions
for all eligible historical producers before using this bound. Even one
unit per visited byte in both passes would exceed the 64-head drain
threshold by 17,718,466. Four per byte on the conditional 19-head calculation
would leave 6,427,503. Neither rate is an established work price. Combining
these ceilings cannot demonstrate an actual overrun.

### Tighter calculation on the canonical writer

From introduction of the MS-147 writer in
[7c0ef5b2](https://github.com/trickle-labs/rockstream2/commit/7c0ef5b247ba4b794afc0305be6e2ec2e3dbcf6d)
through the [allocation change](prefix.md#command-funding-before-mutation),
the source, Sales, paired, catalog and snapshot encodings are unchanged.
The pending overflow and private traversal repairs change control decisions
or copy order. They retain the following widths, which the replay checks
separately from the wider pre-mutation prices.

| Record | Key bytes | Value bound | Writer constraint |
| --- | ---: | ---: | --- |
| C or O | 9 | 223 | Compact escaped customer or three signed i64s |
| B | 18 | 223 | `control_batch_measured` emits identical source values under generation keys |
| P | 9 | 43 | `project` writes two signed i64s, or preserves the prior projection on failure |
| S | ≤33 | 64 | `sale` and the decimal encoding above |
| Catalog | 7 | 1,024 | Only on initial publication |

At each non-head data position n set p = 129 + 11 × max(1,bit_length(n)).
The variable portion of R can use max(18p + 5×223, 33p + 5×64, 7p + 5×1,024).
Keep the rest including every tree allocation. Relative to the correlated
table this saves 8,930,580 on P at w = 64, 9,014,380 at w = 19, and
7,225,065 on Q. The additional 1,185 possible overlapping rows use n = 0.

A complete source admits 65,536 bytes including keys. The single pending
snapshot comes from an admitted source and adds nine bytes per key. Even a
frozen projection came from at most 32 orders. Allow 32 Sales rows as well.
Together these records need at most U = 2×65,536 + 9×1,024 + 32×(52+97)
= 145,056 key and value bytes. Apply the production live row prices to these
widths. The restore debit is at most 5×(U+1,031+121) +
121×(1,024×91 + 32×106 + 39+37) + 65,536 = 12,491,468.
Capture substitutes a 98,309-byte head for the owner, uses 44 comparisons
per actual key byte and retains all movement terms. That sensitivity becomes
9,205,878. For Q keep both 44×33 probes, allow 241 bytes per equality plus
adjustments for nine heads and the single catalog. This gives 26,647,242.
All depth and metadata sensitivities remain in full.

| Revised maximum X | Writable or inspection | Drain |
| --- | ---: | ---: |
| 64 physical WAL heads | 385,191,509 | 95,333,975 |
| Conditional 19 | 597,271,006 | 307,413,472 |

The same writer shape also limits concentration of local index reads.
Group selected files by L0 or sorted run, at most nine groups. Under the
retention argument, each group ends at a complete batch boundary and keeps
at most one non-owner version per key. A retained put is current at that
group's end. A superseded key with a later delete in the same group can
contribute a tombstone or disappear. This uses contiguous oldest compaction
and disjoint output ranges, including on resume. Thus each group contributes
at most U bytes of non-head, non-catalog live data even with many tombstones.

For a group with n non-owner versions, pay 56 bytes for key and framing on
*every* row in addition to U and allow two owners of 144 bytes each. By
`sst_builder.rs::add` and `format/block_v2.rs::would_fit`, a nonfinal block
before an ordinary row contains at least 4,096−264+1−2 = 3,831 bytes
excluding the two-byte restart count. Exempt blocks containing or immediately
preceding a head or catalog. These can disrupt four boundaries per group,
at most twenty overall. Write e for the sum of bᵢ−1 in one group. Then
3,831e ≤ A + 56n where A = U + 288 + 4×3,831. With Σn ≤ N the total
excess is bounded by floor((9U + 17×144 + 56N)/3,831) + 20 = 481.
The sum of the squares of individual excesses is at most Σe², which is
at most floor((9A² + 2A×56N + (56N)²)/3,831²) = 40,213. Inserting both
bounds into Σ(1+bᵢ)(96bᵢ+64) gives **4,275,520 visited bytes per pass**.
Even four illustrative units per byte on both passes would leave 61,129,815
under the 64-head drain estimate. This refinement requires the full group
and codec premises. It does not price block validation, engine scans or
failed reads. No cache or durable encoding change is assumed.

## Remaining route obligations

Every row below contributes to X to the extent its work is not covered above.
The counts come from application calls and the [physical ledger](../../crates/rock-cli/src/native/recovery_budget.rs).
Calls to SlateDB can themselves generate multiple dispatches, decodes and
allocations. No conversion from PUT credits, elapsed time or object count
to aggregate work is established. Include issued work on denied, uncertain
and interrupted prefixes through settlement.

| Route and production site | Calls and dimensions | Remaining accounting |
| --- | --- | --- |
| All, `mod::start`, `db::prepare` | One startup including configuration, SQL plan, format, installation, mode and initial inventory. One latest manifest and one jobs read. At most one active online job and one sorted run. One demand computation over manifest, jobs, writer and compactor epochs, sequence, WAL including lookup guard and sorted run | Exclusion, clocks, predecessor settlement, object paths and versions, LIST pages, parsing, definition, eligibility, reservations, rejection and both meter checks themselves have no separate full debit |
| Read-only refusal | May stop in setup or P, before builder. A short allocation stops before even the initial inventory | Price partial reads and local validation on failure, including computation before a failed charge |
| Identifier or reserve refusal, `prepare` | Mutually exclusive fallback. Identifier refusal may collect without pruning. Reserve refusal may read checkpoints once and wait up to two seconds for expiry before cleanup. At most one collection and one new inventory. No builder, live restore or Q | Recheck identifiers and physical headroom, price settlement and the independent cleanup attempts below |
| Stock or inspection, `Authority::open`, `activate` | One builder and epoch claim, WAL fence and replay, prior owner GET, live scan, pre-owner delivery clock check, owner commit, flush and durability, activation flush, manifest and owner readback | Repeated SST and WAL reads including engine replay, filters, checksums, sorting, decoding and flush publication are outside verifier fetch. Preserve writer and compactor claims separately |
| Drain, [exclusive replay](../../crates/rock-cli/src/native/recovery_drain.rs) | Recheck WAL end. One builder with WAL writes, compaction and GC disabled. One live restore, one capture, one owner GET, owner-only PUT and memtable flush. Standard drain close without another requested flush. Reread manifest, run Q and final inventory, check budget and emit result | Price every engine scan, index and publication including close and failure. No pending extension, cancellation, READY, source feedback or user delivery |
| Stock or inspection, `startup_collect` | Up to 48 polls of current manifest and at most 48 jobs reads, 250 ms sleep after a failed poll, then one collection | Price each revision even if unchanged. Five GC classes check expiry. Include delete batches, up to two prune attempts and two boundaries under the startup checkpoint predicate. No reclamation credit from elapsed time |
| Pending, `online::recover`, `expire` | One pending admission if present and at most one extension check. Up to five expiry calls through READY, one before inspection. At most one terminal cancellation across recovery and expiry, with up to 1,024 tombstones and one control head | Price revalidation, transition, serialization, WAL, durability, failed or late output and settlement. Expiry can cross after extension. No pre-READY application progress step |
| Serving, `Authority::admit_inner` | One inventory per pending admission, at most one more for ordinary admission when no longer pending. No second online startup GC. Snapshot dispatched debt before each LIST | Recompute next WAL and physical grant without forgetting concurrent or unconfirmed attempts. A pending cancellation after the ordinary check still uses the protected terminal |
| [CDC](../../crates/rock-cli/src/native/cdc.rs) | Two startups × 64 frames. At most 21 bounded queries, each ≤64 frames, 32 data rows, 16 KiB row payload, eight fields of 128 bytes. One START_REPLICATION reply. Frame buffer 16 KiB + 30 bytes. One 34-byte initial feedback payload | Five queries for connect, seven for stream, four for retention, five for feedback recheck. Each catalog costs three queries and slot two. Count partial frames, validation, mapping, feedback deadline and failure close |
| [Direct](../../crates/rock-cli/src/native/direct.rs) or CDC, `serve` | Direct uses one generation token instead of CDC. Both check authority and delivery time and attempt one READY response with partial writes and 1 ms waits on backpressure | Charge delivery and pin validation and output through actual readiness. No Ack or client delivery before READY. A deadline check alone supplies no work tariff |
| Inspection, `inspect` | One standard close and one requested result plus view, lifecycle, protection, epoch and lineage. No source resume or READY | Price serialization, output and failure. Stock close on resume error and failed-prefix disposal also need coverage |
| Stock background work, `writer_settings`, `OnlineScheduler` | At most one concurrent merge, including inherited Running state. Four stock L0s, possible earlier drain occupancy, SR0. Poll interval 250 ms, heartbeat 5 s, timeout 8 s | Concurrency does not bound resubmission count. Include every input read, split output, abandoned part, job status, checkpoint, heartbeat, conflict refresh, final metadata and standard shutdown. Require joint proof with 12 s stage and 20 s activation deadlines |

### Physical reservations and limits of this calculation

[Dispatch](../../crates/rock-cli/src/native/recovery_dispatch.rs) charges each
allowed attempt before transport. A pool starts with 1,024 calls. The control
pool covers preflight. Activation sets work and control pools, and a funded
pending or ordinary refresh can set each again. Cleanup has a separate control
pool. A WAL PUT uses its own append slot. Request and accepted response bodies
are each limited to 2 MiB. One pool times the response ceiling alone gives
2,147,483,648 bytes. This loose bound fails to certify X. No such valid
history follows from multiplying the two limits.

| Stage | Work PUTs and bytes | Other protected amounts |
| --- | --- | --- |
| Stock | 25 and 768 KiB | Startup GC 4 and 256 KiB. Empty fence and owner WAL up to 512 KiB. Preserve recovery grant 64 and 4 MiB |
| Drain | 6 and 256 KiB | No WAL or GC. Preserve drain grant 62 and 3.5 MiB |
| Pending refresh | 21 and 1 MiB | GC 4 and 256 KiB. Separate 512 KiB WAL slots for batch and terminal. Capacity cancellation gives no replenishment |
| Ordinary successor | 111 and 3 MiB | Control 8 and 1 MiB, one WAL up to 1 MiB, total 120 and 5 MiB |
| Offline cleanup | Two independent grants of 4 and 512 KiB each | One allowed prune of 524,248 and two 20-byte boundaries consume the entire byte grant. Protect its manifest ID separately |

Effective inventory plus each required reservation must stay strictly below
768 objects and 48 MiB. Pressure begins at 256 objects or 16 MiB. Count all
issued attempts before release by fresh evidence. Incorporate actual metadata
sizes every time they recur. A normal, Low, High or terminal branch changes
the typed successor vector, possible drain count and remaining opportunities,
not the per-command floor or logical cleanup debit. A denied candidate cannot
replenish either. Neither a spare count with zero bytes nor spare work in a
different pool can pay for the next publication.

To close X, correlate the listed object sizes and actual revisions with every
internal visit and dispatch, including partial and error replies. Bound future
metadata and split outputs before mutation. Check the repeated validation and
lifecycle operations against the individual prepayments, then add every
positive difference and the uncaptured setup and disposition work. Verify the
joint maximum on each branch under the unchanged reservations, including
interrupted mixed jobs, both terminal outcomes, cleanup failures, last
opportunities and historical stores. Until then the allocation guard cannot
certify completion, and these sensitivities cannot justify a new rejection of
a supported store.
