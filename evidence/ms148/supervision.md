# MS-148 · Recovery after the last Low retry

**Original proposal blocked at independent design review.** Decision proposal for [#773](https://github.com/trickle-labs/rockstream2/issues/773) following [reconciliation](recovery.md). That proposal made no change to [ADR 0024](../../docs/adr/0024-object-native-commit.md), [PI-01](../../docs/planning/requirements.md#binding-product-invariants-p0), accepted profiles or production. L3, L4 and dependent L6 remain open. The historical subtraction identifies no executable retry.

## Isolated dispatch and recovery checks

The [launcher](../../crates/rock-cli/src/native/mod.rs) now dispatches a single explicit
[permission](../../crates/rock-cli/src/native/supervision.rs) per existing invocation.
[Prepare](../../crates/rock-cli/src/native/db.rs) consumes it on entry. There is no
automatic CLI issuer or controller restart. Both inspection commands still require
exclusive custody. The earlier proposal and observations below describe the original
decision boundary.

Only a debug test built with `test-publication-gate` can issue two automatic slots
of 2B each. Every dispatch spends one before starting work. The
[selector](../../crates/rock-cli/src/native/online/tests/ms148_recovery.rs)
binds the installation, Sales CDC profile, overlap mode 5, query and route.
Its independent inspection of durable state supplies the next step after interruption
or a successful mandatory drain. The driver assumes exclusive custody and settled
effects. These diagnostic reads are outside both slots. Operational use would
require a priced routing probe and evidence of settlement, including late effects.
Any real process or tool invoking an explicit command remains responsible for its
authorization. No object, restart or unspent balance represents such authorization.

On the automatic path a wrong step, terminal grant, two prior fences or gaps,
or inadequate reserve stops before fencing or fallback collection.
[Budget checks](../../crates/rock-cli/src/native/recovery_budget.rs) probe all seven
identifier counters on a copy, retaining their protected successor. Stock checks
one failed fence and one Low round plus seven more WALs. The cancellation,
six acknowledgements and next update need up to 1,025 + 6 + 129 = 1,160
non-owner versions. The existing 1,186 sequence allowance also covers the owner.
Stock with more than 62 files suspends, including 62 growing to 63 after a fence.
A first 67–68 file drain checks six grants, or five after one gap. Explicit
dispatches keep existing inventory thresholds. These are necessary checks for
the isolated histories. They do not prove admission across every barrier, close,
resource limit and physical successor.

Run the feature selector in [Replay](recovery.md#replay), then repeat the same
command with filter `ms148`. At Low/709 two interrupted automatic opens exhaust
the controller. Even an independent automatic authorization refuses the last
opportunity with unchanged inventory. A separate explicit open completes it,
or a third interruption leaves both routes exhausted. The completed branch
checks the WAL refusal before update 18, durable sequence 20, 7,050 remaining
versions, and 16 more updates after a separately funded reopen. This uses
SlateDB with an in-memory object store. The loss test exits child processes
without destructors before and after dispatch and checks that replacement
processes get only the explicit single command. It exercises volatile permission
loss separately from storage recovery and covers no real worker handoff.

## Maintainer decision

Authorize a separately funded full retry and last-attempt admission policy before enabling either. The proposed controller can issue **at most two automatic commands per authorization**. Protect the second for continuation of the first. Hold the final physical opportunity for explicit intervention, even if it would fit automatically. Losing the supervisor forfeits the authorization. Require a new explicit grant after exclusion and reconciliation. This avoids a new durable progress record. No authority for automatic renewal follows from object-store state.

Keep 210,773,846 unavailable to construction pending proof. This reduces the construction ceiling to 1,789,226,154. The actual retry guarantee would come from the second slot. The alternative raised by independent review is to replace the historical floor with that second slot alone. It would restore 210,773,846 per operation but change what can be spent inside a single operation. **No such release is approved.** If the floor must instead buy a specific in-operation repeat, identify that repeat and reprice it. A complete new activation cannot be that repeat. Neither a new meaning for the reserve nor a new operating commitment can follow from merging this evidence.

## Discriminator

[Selector witness](../../crates/rock-cli/src/native/online/tests/ms148_recovery.rs) on the reconciliation revision with only additive tests. Run the feature command in [Replay](recovery.md#replay). Use three independent 1,024-row seeds. Interrupt the first stock open after manifest advance, drain under exclusion, then start at Low/709 with manifest and verified epoch 3, sequence 2, input cut 1. Close without flushing after two further stock fences and complete cold reconstructions. With no gap, k trailing empty fences means epoch 3+k. No object editing, synthetic identifiers or changed storage parameters. Real SlateDB over the in-memory test store, no HTTP or process crash. Each independent attempt starts with 2B except the explicit injection. Only the store transfers application state. Diagnostic reads and the counterfactual replay are outside the operation.

| Last legal stock at k=2 | Observation in one run |
| --- | --- |
| Complete | 750,796,608 through restore per Low entry. Publish owner, check all 16 Sales groups, pass the delivery barrier and update 2→3. Reverify sequence after close. |
| Interrupt again before owner | 750,796,374 each. Epoch 6, k=3. Fresh stock and drain both refuse after 348,814,078 each. |
| Inject a one-unit short construction allowance | Through-restore need 750,796,556. At 750,796,555 the builder has already fenced when filtered result reconstruction fails. Replay with exactly the required allowance and identical pre-restore debit on the same open snapshot leaves zero. Discard both engines. Both fresh routes refuse after 348,814,260 each. |

The third interruption exceeds the documented two-interruption protection. The short input is **not** a CLI budget. These are tests of the proposed admission boundary. Neither demonstrates an in-profile 2B overrun. They disprove using late metering alone as pre-admission protection. Empty fences add zero fetched bytes here. Prices vary across stores with encoded lengths.

[prepare and stock_retry](../../crates/rock-cli/src/native/db.rs) reject Low/709 when trailing fences plus epoch gap exceed two before choosing either route, even before terminal grant selection. Both refusals preserve manifest ID, epoch, sequence and fence count. Cleanup cannot discard required WAL or rewind a writer epoch. No count of new logical vouchers makes that store writable by these routes. A policy which spends the final opportunity automatically and promises later external recovery solely by restarting is unsound.

## Proposed contract for review

1. Under confirmed exclusion and quiescent I/O the external supervisor debits an entire 2,000,000,000-unit slot **before** dispatch, including preflight refusals, inspections and either drain stage. Each slot admits one command on one installation, profile and intent. Refuse underfunded slots before building. No transfer or refund. Within the slot reserve 210,773,846 untouchable and prepay activation including 22,610,918 logical cleanup, delivery and engine initialization. Meter all remaining verification and reconstruction against the balance. Require a proof of completion and successor funding before the first builder write. Corruption, missing proof, insufficient physical or logical funding and ownership uncertainty fail closed before publication or feedback. Before admission of ordinary work, complete owner activation, collection, pending renewal or terminal disposition, and readiness checks. Drain ends after flush, close and independent selected comparison. Failure ends only with exclusion and settled effects. No internal renewal, including after partial completion.
2. Protect **one full re-entry after an interrupted operation** by committing a second entire independent slot before starting an interruptible first attempt. Keep the historical floor inside each slot even if unused. A re-entry costs its complete newly selected path, up to the same construction ceiling, with its own cleanup and protected floor. The old floor alone cannot pay even 339,269,010 fixed startup. Do not charge an extra 2B to the first slot. Retire its unused balance permanently. No in-command retry. Reuse only freshly verified durable effects. On confirmed loss, after exclusion and I/O settlement, re-read inventory, epochs, selection, suffix, versions, receipts and obligations. Recompute typed IDs, grant and successor path before mutation. A required drain consumes its own slot, as does a later writable reopen. Success establishes a checked continuation or the authoritative writable cut. Failure confers no new permission. This proposes a meaning for the prior unassigned protection and needs review.
3. Bound one authorization to **two automatic dispatches (4B)**, then suspend, even across supervisor loss. Only one explicitly launched controller may spend it. Keep the installation, authorization, spent slot count and disposition in that controller for its lifetime. Spend before spawn, including failed launches. Controller death or ambiguous handoff burns every remaining slot and suspends. Disable automatic controller relaunch. No durable side ledger. No external record supplies data or proves ownership. Existing durable evidence always wins. Only retry settled transient interruption or follow a verified mandatory continuation. Never infer automatic permission from a new process, successful collection or elapsed time. Stop earlier on success, invalid evidence, conflict, deadline, funding loss or exhausted route. Require distinct explicit authorization on suspension, with new finite funding and unchanged durable attempt debt. After dispatch of the second slot there is no automatic third entry. An independently commissioned offline cleanup consumes a dispatch and its own physical allocation. Never divert the protected second slot to unrelated work. Keep both four-PUT/512-KiB pools, all outstanding debt, tighter stage limits, monotone IDs and [physical successor rules](../../docs/reference/native.md#experimental-ms-110-recovery). Logical slots promise no extra physical attempts.
4. Hold the final legal opportunity for a separately authorized single 2B dispatch under restored service. This applies to scarce typed successor grants and final High, High-to-Low and Low/896 drains as well as Low k+gap=2. Require the check inside the existing verified prepare path before builder admission. Neither inspect command is a read-only probe. A supervisor that needs an earlier routing decision must use a separately priced nonmutating check and still reverify at admission. That dispatch assumes no further interruption. An interrupted final dispatch escalates without a claim of recoverability past existing interruption limits. Require uninterrupted timely I/O and scheduling, valid clocks and source continuity, exclusive custody, fair external continuation, confirmed eligible collection and sufficient independently established continuation grants. Under those assumptions and a proven work bound each supported path must finish the finite remaining drains and writable activation, then admit the distinguishing in-envelope update and delivery on ordinary resources. The Low example spans at most 6B across two automatic dispatches and one explicitly authorized last chance. This is not a global three-command bound for the entire drain graph. Each new grant requires human intervention. Safety applies even when progress assumptions fail.

## Proof and correction required before adoption

Retain the [charge equations and historical comparison](recovery.md#prices-and-correspondence). For MS-147 nonfresh commands subtract the protected floor and fixed 339,269,010 **once**, leaving 1,449,957,144 for variable work. Budget a first selected scan P plus WAL W and restore R, plus post-flush selected Q only on drain. Include every repeated read, seed and match. Q depends on exactly the new manifest, with changed owner and promoted suffix. Prove coverage of capture, equality, live receipt, lifecycle and terminal activity, or add the uncovered cost. Demonstrate the bound before admitting the builder on existing stores. A tighter cold guard alone could strand them. Preserve fresh 4B and prior formats.

In particular [selected](../../crates/rock-cli/src/native/recovery_tail.rs) enforces 128 heads and 1 MiB on **each selected image**. The version ledger does not by itself establish either limit after promoting WAL heads. Prove preservation at writer admission and before drain, including existing stores. A post-flush check alone is too late. No reachable overflow of either guard has been established. The same distinction applies to scans with no separate debit. Establish which prepayment covers each before adding charges. [Startup](../../crates/rock-cli/src/native/mod.rs) currently ends the meter before owner commit. Keep recovery accounting active or prove and bind the full prepayment through collection, renewal, cancellation, expiry and feedback. Confirm the first update and actual subscriber delivery separately. This test has no client or sink, no direct input, no concurrent maintenance campaign and no HTTP dispatch accounting.

Prefer the current single authority, an explicit protected counter partition, pre-builder admission and the external finite controller. No credit for private results or arbitrary SDK retry. No duplicate debit has been proved removable. Model the Low decision and cumulative failure separately from the existing maintenance abstraction. Require full path correspondence, typed continuation and negative controls before a positive decision. Extending Low after exhaustion would require a separately reviewed recovery transition, physical proof and crash tests. Clearing fences, deleting a protected suffix, creating another authority or reducing the workload is unacceptable.

### What the enforced numerical caps buy

[Independent integer calculation](test_recovery.py) for successful checks of canonical writer output. Use the [reconciled prices](recovery.md#prices-and-correspondence) with the following correlations. This bounds a subset of the bill. It can overestimate that subset even on a successful operation.

* A selected scan has h ≤ 128 unique heads in 8,192 non-owner slots, o ≤ 8,192 owners outside them and at most min(1 MiB, h × 96 KiB) head bytes. Key/sequence uniqueness is checked by Versions. The [five bounded maps](../../crates/rock-cli/src/native/state/lifecycle/preflight.rs) supply at most 160 items. Charge the direct receipt price for either prefix, depth V(5,8191), and 32 × (8192 + o) comparison work per selected head. The 29× byte term covers 25× processing plus both adjacent comparisons at 2× each. When the first new WAL head is matched to the last selected head, the comparison costs twice the sum of their actual lengths. Each endpoint contributes twice its own length from its 29× allowance. Keyed replacement is disabled.
* [WAL classification and verification](../../crates/rock-cli/src/native/recovery_tail.rs) admit at most one head and one owner per file by strict key order. Data and controls must be at zero-based index below 64. Seed at index 1 and overlap at 0 also fall in these positions. Thus w ≤ 64 physical WAL heads at 29 × 96 KiB each, same fixed price, V(5,0) and no selected comparisons. No extra fee for matching a parent on the overlapped batch. Allocate a seed term at most once in selection and once in the WAL per first pass, once more in post-drain selection. Physical sequence one cannot recur within a single selected key or a contiguous fresh suffix. A control at source sequence one does not create another physical sequence-one row.
* At most 8,192 + 1,185 physical non-owners on the first pass, with the second term only for possible exact overlap. Subtract h+max(w−1,0) guaranteed head slots. Price remaining records at k=33, v=1024 using the deepest 8,192−h−max(w−1,0) positions (preceding counts h+max(w−1,0) through 8,191), plus 1,185 at depth zero when allowing overlap. This also dominates the case where one WAL head is itself in the overlap, since WAL non-heads all use zero. Each additional head replaces at most one of these row prices with a strictly larger fixed fee, so the largest caps maximize this relaxation. For Q remove the whole WAL allowance and use newly selected counts. Charge only one shared 48 MiB fetch cap per pass, including the zero-byte boundary check.
* Owners use k=5, v ≤ 116 from nine prefix bytes, 63 installation bytes including any direct marker, two decimal u64 fields and four separators/tag bytes. Price selected owners at preceding count 8,192 and at most one per WAL file at zero. Fences add no record charge. Budget live scan after the head at 2,114 × R(33,1024), since capture includes the head and omits owner. Include 65,536 direct restore work. This gives 27,864,636 on a valid bounded live image.

| Route | P + W | Q | Remaining for both kernels, reads and uncovered work after fixed prices, live scan and retry |
| --- | ---: | ---: | ---: |
| Stock, 66 files | 913,864,267 | 0 | 508,228,241 |
| Drain, 68 files | 913,868,159 | 598,726,964 | −90,502,615 |

The negative number is a **proof deficit in this relaxation**. It cannot establish impossibility or justify a refusal. Even P and Q may be far smaller together. For sensitivity only, substituting 32 heads and 32 owners in each scan and five WAL heads leaves 780,550,040 on drain. Those are hypothetical parameters, never proposed guards. The [Phase A](README.md) samples do not establish them. Conversely, 197,751,198 is a hydration sample, so twice that value cannot close even the stock row.

The smallest missing proof is an inductive bound on **surviving versions per key** under the pinned SlateDB flush, replay and compaction retention rules together with the maximum uncheckpointed head sequence gap through pending and terminal writes. SlateDB 0.18.1 `flush.rs::compute_flush_retention_seq` uses the greater of durable sequence and table end with WAL enabled, durable sequence alone without WAL, subject to active snapshots and transactions. The retention iterator can keep newer versions plus a boundary. The compaction worker uses the manifest minimum and resumed work can preserve an older context. Establish the induction across lost writers, durable watermarks, snapshot pins, active jobs and partial freezes, including pre-existing stores. Re-evaluate P,W,Q with that bound and a static charge bound for customer-first one-row replay, at most 32 order probes and both result reads. Allocate the currently implicit work, particularly snapshot metadata versus owner membership, live digest and drain capture. A new survivor cap enforced only at recovery would beg the question. Stop before production if the induction or compatibility proof fails.

### Model correspondence

The [Low module](../../models/g2/maintenance.qnt) starts **after** drain and explores one episode with one slot per launch. Every dispatch consumes a whole slot. Within it the model holds back the floor and tests the remaining construction allowance separately. Use the short arm prices of 348,814,260 through verification including prepaid cleanup and 750,796,556 through reconstruction. The frontier between them is the irreversible fence. Its one-short refusal precedes the fence by design, unlike the injected Rust failure. Loss includes quiescence. A timely authorized last dispatch can publish and update. Loss instead leaves only escalation. Reset, unauthorized dispatch, cleanup loss and retry theft are directed negative controls. The original Normal cumulative demand is an arithmetic control. Run [G2 checks](../../models/g2/check.sh) for directed tests, seed 557 simulation and bounded verification. This model assumes exclusion and valid evidence. It does not derive prices, verify a persistent controller, cover all physical or pending transitions, or prove liveness.
