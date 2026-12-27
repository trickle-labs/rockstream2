# MS-148 · A committed result that cold replay cannot rebuild

**BLOCKED · [critical PI-01 incident](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8100159426).** On the opt-in MS-147 developer path a legal indexed `NOT IN` publication passes durable verification but cannot be restored by either route. This defeats [L4](../../docs/planning/ms148.md#decision-and-question) even under uninterrupted recovery. Hold affected merges, release and promotion. Preserve the objects under exclusion. Avoid further attempts at the same deterministic failure. This is evidence and containment only. Production, durable encodings, [ADR 0024](../../docs/adr/0024-object-native-commit.md), the historical MS-147 acceptance and the [original reconciliation](recovery.md) are unchanged. No phase advance.

## Reproduction

Base `ff117a3528738f64692b553efd82821b1b91da66`. Four independent stores over SlateDB 0.18.1 with production settings. [Selector](../../crates/rock-cli/src/native/online/tests/ms147.rs) and [witness](../../crates/rock-cli/src/native/online/tests/ms148_recovery.rs) use a test source, Sales delivery and the actual Q10 binding. No transaction exceeds 32 ordinary changes. The native schema permits an unmatched order with customer ID zero. Both sides of the [query](../../crates/rock-sql/src/lib.rs) use NULLIF on zero. A NULL on the right means no customer passes the filter here.

1. Seed customers 1 through 32 with distinct regions r1 through r32 and order (100, 0, 2). Build, verify and activate indexed view 1 at source cut 1. During the build even the customer-only first turn fits. Check the empty result.
2. After version and subscription admission insert customers 33 through N in a single update. The warm index already contains the order. Check the empty result again. Close at source cut 2, Slate sequence 4, discard worker state. Read the latest manifest and verify the selected objects, owner and empty suffix. Stock starts at epoch 1. For drain, first interrupt a prepared stock builder immediately after manifest epoch 2, before its fence.
3. Use a full independent 2B counter per entry. Run stock open and restore, or exclusive drain including its restore before owner flush. A sample from the initial test revision `ce5f73f5cc08ec49dba1f16dfa35792d82091d81` follows. Encoded lengths vary.

| N | Versions free | Stock through restore | Drain | Outcome |
| ---: | ---: | ---: | ---: | --- |
| 63 | 8,057 | 356,245,064 | 362,382,205 | Stock restored. Drain completed its selected comparison. |
| 64 | 8,056 | 356,474,886 | 356,474,880 | Both fail with `missing contribution or full result`. |

[State restore](../../crates/rock-cli/src/native/state.rs) feeds [restore_view](../../crates/rock-cli/src/native/state/lifecycle.rs) the ordered live map. C precedes O. At 63 the last 31 customers and the order arrive in the same turn. [View::apply](../../crates/rock-cli/src/native/view.rs) removes affected prior contributions and evaluates the new endpoint with the order present. At 64 the second turn consists entirely of customers. [Application::emit](../../crates/rock-cli/src/native/view/application.rs) attempts a 33rd distinct region before it can see the order in turn three. The selected result needs zero rows. Changing the private traversal to order first in an isolated indexed View on the identical 65 images succeeds with turns 32, 32, 1 and independent verification against the canonical map. The negative case remains an assertion about current behavior. Convert it to required success when fixing the defect.

The 63-customer controls also exercise continuation. After successful drain use a separately authorized stock command. In both arms activate the restored owner, then atomically delete customers 33–63 and the order. All 32 previously suppressed regions must appear once, sorted, and the final sequence must reverify. The 64-customer arm cannot reach that update. Equal region strings can instead overflow the per-row weight limit on the same intermediate prefix.

Both failures advance manifest epoch once. Stock leaves an empty fence. Drain leaves another epoch gap. The test reverifies sequence 4 and unchanged selected sequence and version balance. Failure precedes owner publication, readiness and feedback. Neither WAL promotion nor compaction can change the canonical C-before-O order. The latest head and keys suffice to describe the right answer, yet even the first uninterrupted stock attempt cannot reconstruct it. Refusing this state earlier on open would still strand it. There is no safe continuation proof for all existing stores. No claim of byte loss, live CDC acknowledgement or transport qualification follows from a task-local store.

## Funding result

The maintainer approved the [contract proposal](supervision.md#proposed-contract-for-review) as a **proof basis only**. One controller spends a whole 2B slot before launching one command, through settled failure, complete writable activation or the final drain comparison. Its second slot is protected for settled transient loss or mandatory continuation. Retire balances, burn unused slots on controller loss, suspend at two automatic dispatches (4B), and reserve scarce final opportunities for explicit intervention under restored service. No counter restart inside a command, durable authority from the controller or restoration of physical debt. A full retry repeats selection through disposition under fresh admission. Each slot still holds 210,773,846 unavailable. The floor alone cannot buy even startup. Deterministic reconstruction failure escalates immediately.

### Surviving versions

This narrower calculation applies to canonical stores of the pinned MS-147 writer, including direct and CDC, under single-writer exclusion and settled I/O. No new guard or reliance on fixture maxima. Source paths below are relative to the pinned SlateDB 0.18.1 crate's src directory. [Writer and scheduler](../../crates/rock-cli/src/native/db.rs), [drain](../../crates/rock-cli/src/native/recovery_drain.rs) and retention settings are unchanged from the accepted writer.

* Start empty. Stock allows four L0s. A drain disables compaction and retains the default eight. The flusher counts in-flight reservations (`memtable_flusher/tracker.rs`). A lower stock limit after a drain cannot add tables while over that limit. Only the unsegmented tree is used. Online jobs fold consecutive oldest L0s and the previous sorted run, if present, into destination zero. Outstanding or orphan outputs do not enter selection until publication.
* Native sequence snapshots are temporary, released before subsequent writes. Restore and capture scans finish before owner publication. No earlier SlateDB transaction or snapshot is carried through a subsequent commit. Reader copies and retained object checkpoints do not pin such a snapshot. With WAL enabled `flush.rs::compute_flush_retention_seq` uses at least the table end absent older pins. During replay `db.rs:517–531` advances the durable sequence **before** installing each replay table, including WAL-disabled drain. A drain adds only one later owner. With no time retention, merge or expiry, `retention_iterator.rs:138–188` keeps entries above the boundary and at most one at or below. Each L0 therefore contributes at most one head and at most two owners, even across partial flush and loss.
* In `memtable_flusher/manifest_writer.rs:701–717,830–868` the selected watermark advances before the snapshot minimum is attached. That minimum is at least the selected end. Compaction preserves writer fields, and the worker reads the claimed inputs and retention context from the manifest (`compaction_worker.rs:383–395,448–502`). Resume preserves that context over the same inputs, with disjoint key ranges and incremental commits disabled (`compactor_executor.rs:155–175,393–420,489–516`, `subcompaction.rs`, `config.rs`). A later L0 cannot join an older running job. The run contributes at most one of each key across its files. A lost publication either leaves the prior selection or selects its replacement. Neither adds an extra run.
* Thus each selected pass independently has at most 9 heads (884,736 bytes at 96 KiB) and 17 owners. This applies again after promotion. The 128-head and 1 MiB guards remain. Synthetic tests overriding L0 or holding an old snapshot across writes do not establish production reachability. Keep all 64 possible physical WAL head positions from the [verification equations](supervision.md#what-the-enforced-numerical-caps-buy), including any first exact overlap. This is an occupancy invariant, independent of how many freezes occur. The eighth L0 can prevent further flushes on a drain with no compactor. Pricing 64 head positions does not prove their joint reachability, sufficient free L0 slots, a single replay table or a successful drain. A physical proof still needs the maximum uncheckpointed suffix including interrupted builds. Checkpoint lifetime affects physical collection. It is absent from both the flush minimum and the worker's retention argument in this pin. No assumption about the lag between writer-local and durable manifest publication is needed.

### Hydration

[Integer replay](test_recovery.py) bounds current kernel charges under the pinned 64-bit layout with exact input capacities. [State::verify](../../crates/rock-cli/src/native/state.rs) hydrates both engines one row at a time with the same customer-first order. This is separate from the failing indexed application reconstruction. Every customer key is unique. Each order matches at most one customer. There are at most 32 orders by writer admission, including quarantined data. Filtering can omit orders and still drop prior output. Charge that drop to the producing row. This argument cannot authorize processing malformed non-seed images since the live order-count check follows hydration.

* For the native COUNT/SUM plan the input width and backing bytes (d,r) are (2,128) for a customer with 32-byte region and (3,144) for an order. No wide input. [Budget](../../crates/rock-engine/src/lib.rs) and [join](../../crates/rock-engine/src/join.rs) validation, copying, consolidation, scratch, preparation and installation give fixed costs 1,493 and 1,610 (see fixed in the replay). A probe costs d+2 plus (48+r+96) × 22 × bit length of the population. Allow two self probes at prior population i and one at i+1, even on the first row. Pad to 1,024 customer positions for 167,070,528 units.
* Substitute at most 32 orders. Use the largest difference over all positions, two extra bucket units, one cross probe at i, and one match. The match price 887,638 covers comparison, joined backing, delta storage and sort, handoff, [group changes](../../crates/rock-engine/src/count.rs), text keys, two group probes at the reducer's 2,048 steps, inline sum and finish. Allow two projected outputs at 836 each and two subsequent drops at 208. Each substitution adds at most 964,125. Each bounded read costs at most 32 × (2 + 216 × 132 + 836) = 939,200 even where Sales limits groups to 16.
* Total 198,861,728 per kernel with read. Initialization is prepaid separately. On the unchanged 992-customer 32-order Semi fixture, the test subtracts live row charges from the actual restore delta. Sixteen second contributions emit an additional old result and fifteen incur another drop. Each stream costs 197,751,198 + 16 × 836 + 15 × 208 = 197,767,694 before its 393,568 read. The observed pair with reads is 396,322,524. The old sample alone would underprice that admitted fixture.

### Metered subtotal and proof limit

Use the [reconciled equations](recovery.md#prices-and-correspondence) once per occurrence. F = 339,269,010 includes activation maps, seven head allowances, lifecycle, 22,610,918 logical cleanup, turn and initialization. Live rows and direct validation cost at most 27,864,636. Add 397,723,456 for both streams and reads. Price a seed on each eligible selected and WAL pass. Count versions jointly, the overlap only once as extra physical work, and one fetch pool per pass.

| Route | First including WAL | Post-drain | Metered subtotal | Left after floor |
| --- | ---: | ---: | ---: | ---: |
| Stock, 66 files | 563,523,425 | 0 | 1,328,380,527 | 460,845,627 |
| Drain, 68 files | 563,527,317 | 248,265,744 | 1,576,650,163 | 212,575,991 |

These conservative figures bound listed debits on canonical paths, without asserting simultaneous attainability. **No completion margin is established.** The result cap fails independently. The table also cannot establish coverage of implicit work. Allocate live digest recomputation, snapshot metadata and owner membership, capture and selected equality, and check the 33-comparison/three-level edit reservation against four-level trees and global NULL effects. The cleanup formula assumes 80 owner bytes versus up to 116, a 180-unit sensitivity if that allowance must cover the full owner. Verify terminal disposition, expiry, startup collection and delivery through readiness after the meter ends. Preserve both separate four-PUT/512-KiB cleanup grants, stage caps, typed successor IDs and outstanding dispatch debt. No new physical sufficiency result follows here.

## Decision requested

Commission a focused compatibility repair and proof **before** production supervision or Phase B. Test consuming the existing ordered MS-147 image from the order end for private indexed reconstruction. All orders then fit in turn one, including any suppressing witness. Fill the turn with customers when space remains. Keep durable order, canonical verification, original one-row kernel replay, chronological tails and publication unchanged. Cover both active restore and pending snapshot copy for Anti and NOT IN. A pending copy error currently triggers cancellation via run_step_with_profile. Verify that changing its outcome preserves lifecycle semantics. An active copy error blocks recovery outright. Avoid an extra turn, a larger result buffer, excluding existing stores or introducing a new representation. Reprice the change. Require all ten definitions, Anti, duplicate multiplicity, a last-order NULL witness, View-target subscription delivery, genuine 33-result refusal and an update exposing hidden state after both recovery routes.

Before irreversible admission prove the entire successor path under confirmed exclusion, timely storage, clocks, scheduling and source continuity, eligible collection and finite external service. Preserve grant and attempt history even when the next slot is explicit. A valid bound must include all mandatory work and protected reserves before builder mutation and imply continuation after interruptions cease. Require exact and one-short refusal controls before any fence, stale-owner and real failure checks and independent review. Keep L3, L4 and dependent L6 open.

Run [reconciliation replay](recovery.md#replay), Python unittest discovery under evidence/ms148 and [G2 checks](../../models/g2/check.sh). The feature selector also checks the first update after two late interruptions on a separate Semi store, registration, two Sales snapshot pages, end and durable acknowledgement through the command path. This exercises a new subscriber after recovery, without a network client or pre-existing lease. [Quint](../../models/g2/maintenance.qnt) adds a directed projection of the two Q10 prefix lengths and exact/one-short subtotal arithmetic for both routes. Its existing Low schedules model finite authorization separately. Neither bounded checking nor this arithmetic establishes production admission or liveness.

## Compatibility repair

The preceding investigation records the failure before repair. On the unchanged
`d4e07cfa` writer the selector again found sequence 4 and 8,056 remaining versions
at 64. Both failures advanced the epoch. The new pending regression also failed
at resumed backfill of Anti. These are post-acceptance findings on MS-147.
Preserve the [original acceptance](../ms147/README.md) and hold promotion
pending the remaining [recovery gate](../../docs/planning/ms148.md).

[Private construction](../../crates/rock-cli/src/native/state/lifecycle.rs) consumes
the existing C-then-O order from the end only for MS-147 indexed Anti and NOT IN.
For a snapshot of length N, copying positions a through b exclusive uses the
reversed interval [N−b,N−a). These disjoint intervals exhaust the snapshot.
All orders (at most 32) are in the first turn. A turn evaluates the new endpoint
after staging all images. Hence every copied customer encounters its final
matches and the final empty/NULL status. Each prefix contributes a subset of the
final bag, including each multiplicity. The canonical verification scan, live
kernel hydration, persistent keys, encoding and seals are unchanged. There is no
extra pass, whole-image copy, larger turn, new index or output exemption.

Left and NullableLeft retain at least one distinct row per customer key.
Replacing a placeholder removes it first. Semi only adds memberships under
insertion. Distinct, Grouped and both regional results have at most one group
per contributing order and Scalar has one pair. Those eight definitions and
earlier profiles keep their traversal. Chronological transactions and pending
tails still apply whole, in commit order. An oversized initial cut still cancels
even if a later transaction would suppress all of it. Scratch loss restarts
from zero under the original expiry. Verification precedes installation.

Run `cargo test --locked --offline -p rock-cli --bin rockstream --features test-publication-gate ms147_`
and [G2 checks](../../models/g2/check.sh). The [pending cases](../../crates/rock-cli/src/native/online/tests/ms147.rs)
exercise two successive changes of the same order, lost scratch, Anti support 32,
negative IDs and amounts, the last possible NULL witness of a full first turn at
1,024 images and genuine distinct or duplicate overflow at 33. The [selector](../../crates/rock-cli/src/native/online/tests/ms148_recovery.rs)
retains the old forward-order failure and now requires both sizes to recover by
both routes. At 64 the distinguishing transaction removes customers 33–63
and retargets the NULL order to 64. At 63 it deletes the order. Both expose
exactly r1–r32. A separate View subscriber acknowledges the empty snapshot
before shutdown and the four delta pages' end after recovery. The Sales arm
keeps the original sequence and version assertions. See [#773](https://github.com/trickle-labs/rockstream2/issues/773)
for replay of the pre-change objects and revision evidence. These task-local
SlateDB tests exclude HTTP, CDC and live qualification. The [privateBuild
model](../../models/g2/maintenance.qnt) abstracts verification and storage.

## Command funding before mutation

For nonfresh MS-147 only, [prepare](../../crates/rock-cli/src/native/db.rs)
requires one active 2B allocation with exactly F already debited before the first
inventory. [Counters](../../crates/rock-cli/src/native/counters.rs) removes
210,773,846 from both available and initial balances. Reported work therefore
still includes F once. The 22,610,918 cleanup prepayment inside F cannot fund
verification. This leaves 1,449,957,144 for the rest of the metered operation.
After read-only verification, require at least 425,588,092 for live restore and
both kernels, plus 248,265,744 on drain for independent post-close verification.
Both checks precede offline collection and the epoch claim. No verification
credit returns on a lost reply. [Startup](../../crates/rock-cli/src/native/mod.rs)
keeps that meter through READY or inspection. Drain retains it through final
inventory. A new service turn has its own limits.

The compatibility argument uses the [retention proof](#surviving-versions),
including WAL-disabled replay, eight L0s and the single sorted run. The original
128-head, 1 MiB and 8,192-version checks remain independent. No new head count
guard applies. On canonical stores even the larger uncorrelated
[first verification prices](#metered-subtotal-and-proof-limit) leave 886,433,719
for stock before the [inventory charges](funding.md#inherited-running-at-full-l0)
and 886,429,827 for drain. After capture and any heartbeat wait, stock has
at least 869,656,503 before restore. The comparison does not assume compaction
or admission of a malformed store. A malformed non-seed order set can reach
hydration before the order count check. Runtime limits still apply.

[The selector](../../crates/rock-cli/src/native/online/tests/ms148_recovery.rs)
checks the last Low/709 opportunity after two interruptions. Both one below the
observed construction cost and one below 2B must leave the full object inventory
unchanged, including WAL, manifest and compaction revisions. The funded command
then restores and advances the cut. The original exact and one-short hydration
controls run on the same funded snapshot. A separate third interruption still
exhausts both routes. Drain rejects a spent or short command before mutation.
The cumulative counterexamples remain separate arithmetic over these independent
commands. Use the [compatibility commands](#compatibility-repair) and
`python3 -B -m unittest discover -s evidence/ms148`. The adapter exercises
SlateDB in memory. It cannot verify HTTP dispatch, controller custody, actual
process loss or a live source.

This guard covers the listed debits only. The [completion gaps](#metered-subtotal-and-proof-limit)
remain open, including the unpriced work after the last restore debit. Keeping
the meter active does not account for a call that never charges it. No change
to physical grants, storage format, publication or automatic launch authority.

[Work by route](funding.md) reconciles the Sales record width, repeated
validation and storage visits, protected amounts and remaining obligations.
