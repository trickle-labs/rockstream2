# Fixed-size lifetime investigation · 26 December 2026

[Approved charter](../../docs/planning/ms148.md) · [MS-147 reference](../ms147/README.md) · [Resource derivation](../../docs/planning/ms147.md)

**Formally accepted.** The maintainer [accepted MS-148](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8164068114) at `3ebef967e712fde12fdf1343b9470b2a70a74025`. The [closeout package](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8164036776) records the accepted checks and requirement dispositions. See the [assisted lifetime results](sustained.md) and [revised contract](../../docs/planning/ms148.md#ms-148-resource-contract). Preserve the historical holds below as findings at their recorded revisions. The campaign supersedes those launch holds only in its reviewed scope. See the [immutable subscription correction](#immutable-subscription-correction) for the MS-147 developer profile.

## Immutable subscription correction

The [closeout matrix](../../docs/planning/ms148.md#closeout-verification-matrix) and [PR #855](https://github.com/trickle-labs/rockstream2/pull/855) track the correction and the exact-revision integration checks. The reviewed campaign at `17c73214311a07c3227f8569a44755ff96c7f050` remains evidence for supervised operation under its declared bounds.

**Temporal and recovery checks.** The [historical late Renew incident](https://github.com/trickle-labs/rockstream2/issues/773#issuecomment-8119277412) was replayed from the archived selected and absent branches. H and H+1 select an old renewal incorrectly, H−1 selects legally and all absent branches keep the old position. The independent archive oracle rejected 27 mutations. The [revised component cases](../../crates/rock-cli/src/native/online/tests/ms148.rs) exercise expiry at H−1, H and H+1, zero-write Renew rejection, a registration durably selected between the injected authorization and deadline samples, exact retry and signed Ack completion after expiry. The [cold prefix controls](../../crates/rock-cli/src/native/online/tests/ms148_recovery.rs) reopen with replacement elapsed values of 0 and 1,000,000,000 seconds and can resolve the prior Ack receipt without reviving frame access. The [aged pending case](../../crates/rock-cli/src/native/state/delivery/tests.rs) preserves the Ack and independent pin through startup-like Build cancellation past the old slot time. The [bounded G2 model](../../models/g2/README.md#ms-148-immutable-subscription-grants) checks the changed authority, receipt and clock transitions.

**Live upgrade and supervised return.** [The focused driver](../../scripts/native_ms148_ack.py) upgraded a real renewable store from main `17c73214311a07c3227f8569a44755ff96c7f050` to product revision `50a1d41fcdcc97d8c327bc01e3f6a463b1fe7693`. PostgreSQL 18.7, Silo `c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329` and official SlateDB 0.18.1 ran on a fresh disposable 1,024-row lineage. The legacy binary SHA-256 was `44f382ba4c943da281c25e8ce18cc4845087a71473384eb6d371f8562f9cef36`. The candidate binary SHA-256 was `d1a55c3588881df3bc6c5ac09dea4a7786ff70a6214a1ec8ca05e264befcb306`. Run with `python3 -B scripts/native_ms148_ack.py CANDIDATE --legacy-binary BASELINE` under the pinned disposable fixture. The retained raw receipt SHA-256 is `10b121df41b8134dc429007663ab28cded762aea71c752f4398d7613079fb3d2`.

- The worker was killed after selection through cut 25,444,184. The replacement held before D while the client resolved both the queued Ack at 25,443,064 and the lost durable snapshot-Ack reply. The independent pin remained readable. An exact lost legacy registration retry reported an expired handle with selected generation and request. The replacement denied stale pulls while preserving signed end receipts.
- Acquisitions in epochs 2 and 4 changed the binding from generation 2 to 3 at the same cut, 25,444,712. Each cost one registration and one snapshot Ack. The first grant expired during an actual elapsed wait. The stock supervisor selected the existing Low/896 empty-suffix drain branch before the subsequent verified reopen. The new client verified signed successors at 25,445,272 and 25,445,776 against PostgreSQL. Teardown verified the final source position and deleted the disposable fixture.
- Settlement had nine objects, 185,124 bytes, zero eligible obsolete SSTs and zero pending deletions. Recorded version remainder was 5,069, verified selected remainder was 5,092 and the replacement restored at least the former balance. The test spent 4,784 product requests and 11 controls, including five cleanup requests. There were no transport failures, failed deletes or containment stops. Child RSS high-water was 53,493,760 bytes. The full comparison took 74.067 seconds through cleanup.
- The first receipt, SHA-256 `8545c3d1a28c127500f735d1d170c11952773f7d0e7c8f2e188d0f222b497a9c`, passed the cold Ack, expiry and settlement observations. A plain reopen was correctly refused by the exclusive-drain guard. This attempt received no completed reopen credit. The corrected driver uses the reported continuation, tail and suffix to select the already qualified drain. Both fixtures were cleaned up under exclusive custody.

**Preserved qualification and impact.** The correction adds a bounded writer-local table and uses an existing ordinary admission and control for acquisition. It adds no compulsory startup write, new engine record type, alternate authority or reclamation credit. The existing delivery record retains at most four positions. The cold path can finish signed receipts without generating a new snapshot or requiring new access. The old continuity assertions and renewable delivery schedules describe historical behavior. The revised temporal and real-process tests replace those assertions for MS-147 access.

| Existing obligation | Disposition and evidence |
| --- | --- |
| L1 · exact committed cut, SQL parity, identities and source feedback | Preserve the six three-window histories, 36,504 verified updates and Phase B feedback cases. The live upgrade checks the recovered cut, receipt, subsequent signed edits and exact feedback. |
| L2 · Build, snapshot, delivery and retirement | Preserve the Phase C exact B writes, activations, cancellations, Drop and rebuild and Phase D terminal fault cases. Recheck the affected cold Ack, expiry, fresh binding and independent pin. |
| L3 · admission and physical accounting | Preserve the exact resource limits and guard comparisons. The live run prices both optional acquisitions and observes settlement. The six-Ack component still exercises the protected accounting upper bound. |
| L4 · PI-01 and fenced continued progress | Preserve all 39 successful supervised returns and the 48 interruption schedules with their original scope. The live old-store upgrade and cold Ack exercise changed access and receipt treatment directly. |
| L5 · source snapshot and schema mapping | Preserve the 14 Phase B histories and no-DDL custody bound. The 31-to-32 fresh reference and historical byte replay are distinct. The unavailable historical raw trace received no new replay credit. |
| L6 · finite supervised sustainment | Preserve every accepted three-window arm and 65 settlements with zero eligible or pending debt. The targeted history verifies a changed delivery lifecycle after expiry, drain and reopen. The finite return assumptions, resource limits and release scope remain those of the resource contract. |

The [sustained report](sustained.md) and [receipts](receipts.tsv) own the historical results. Keep official SlateDB 0.18.1, standard object storage, exclusive sender custody and definitive prior mutation finality, source administration without concurrent DDL, bounded service intervals and the 1,024-row developer envelope. Independent durable clock and seal obligations retain their existing safeguards. The grant clock uses elapsed time in the issuing writer. Continued access may skip intervening events and requires applying a fresh snapshot. Unattended operation, production and cloud qualification remain outside this evidence. MS-200 remains paused.

**Original recovery prerequisite blocked.** See the [committed NOT IN counterexample, correlated meter and containment](prefix.md). The earlier Phase A and reconciliation records below retain their original scope.

**Maintenance after acceptance.** The [PI-01 incident and compatibility repair](prefix.md#compatibility-repair) concern private indexed Anti and NOT IN reconstruction. Historical MS-147 acceptance and measurements stand. Affected promotion, L3, L4, dependent L6 and Phase B remain on hold pending the complete funding and supervision proof.

Base `f6b532ccea6ae7768b8f675a1b62537b4c234dfd`, verified against origin/main. No production changes. The post-MS-147 assessment (Rockstream-roadmap.md SHA-256 `74e5c2922cd04f140be60d46fff91ae838230b780f814af733ce40429fdb57c9`, §§3–5, independent Neon review and revisions) raised hypotheses. The assessment is a private maintainer decision packet, identified by digest. The maintainer declined the partner gate for lack of a partner. This baseline tests the highest ranked engineering fallback.

## Reproduction and scope

On the base tree, `cargo test --locked --offline -p rock-cli ms147` passed 18 tests. The same package with `--features test-publication-gate native::online::tests::ms147` passed 15. Python unittest discovery with `python3 -B -m unittest discover -s scripts -p 'native_ms147*_tests.py'` passed six and `-s evidence/ms147 -p '*test*.py'` passed three. With the temporary probe present, `cargo test --locked --offline -p rock-cli native::cdc::` passed 11. Python discovery for native_lifecycle*_tests.py passed 36 tests and scripts/native_replacement_tests.py passed 11. These are overlapping filters.

Verified the retained 4,207-line trace SHA-256 `f9e9bb34e8df2c3a428cfa791383cbf13aabf8fd3a3a4347ea984c44a6507520`. Running `python3 -B evidence/ms147/report.py "$TRACE" --json-out "$OUT"` and `cmp "$OUT" evidence/ms147/report.json` reproduced the report exactly. The private input requires maintainer custody access under [#765](https://github.com/trickle-labs/rockstream2/issues/765). This replays the original PostgreSQL 18.7 and pinned Silo evidence at `55c3db36`, without a new live campaign.

The seven original arms (3 small, 1 intermediate, 3 target) grew by one row, made 12 cuts each and forced three settlements. At target the median maximum settled count was 12, activation about 695M work and peak worker RSS about 40.6 MiB. The 1.393 s cold component excludes drain and age wait. Work-phase physical PUT bytes were 2.026 times control despite flat logical data writes. None establishes a steady state or attributes the extra bytes to a particular compaction. Stage 2d records two activations separated by a fifth-tail inline cancellation, rejection, Drop, kill, supervised drain and successful rebuild with subsequent CDC. The generic rejection alone does not identify which guard fired. Independently, the driver uses Sales, valid next operation 4, active parent 3 and current cut. The three B put and retirement pairs at 1,023 rows alone charge 6,138, leaving at most 2,054 against 2,692 required. That predicts ledger refusal before the later pending admission barrier.

## Ordinary updates · structural writer limit

In [native](../../crates/rock-cli/src/native/mod.rs), ordinary CDC checks admission before apply and feedback. Direct intake also gates on reserve. [Authority](../../crates/rock-cli/src/native/db.rs) charges distinct non-owner WAL rows before writing. The [version ledger](../../crates/rock-cli/src/native/recovery_tail.rs) starts from verified selected SST and WAL survivors. Its only in-writer change subtracts. A positive debit per changing commit therefore bounds the uninterrupted writer even at constant live size. If the initial remainder is R and every debit is at least d, the ordinary guard allows at most floor((R − 129)/d) + 1 commits for R ≥ 129. Controls can shorten this. Recovery's 128 surviving online heads are a separate limit. A cumulative transaction count does not measure those heads.

The original probe was repeated in Phase A. The in-memory seed used N−3 customers, three orders, Semi, and a checkpoint. Alternating one order amount between 2 and 3 generated exactly four WAL rows per update (order, paired key, Sales key and head), checked on every transition. Order moves can touch two Sales keys. Delivery control debits add separately. Applying the production state transition and reserving its WAL rows until the next ordinary check refused gave these results.

| N | Verified remaining after seed | Updates | Charged | Remaining |
| ---: | ---: | ---: | ---: | ---: |
| 32 | 8,152 | 2,006 | 8,024 | 128 |
| 256 | 7,928 | 1,950 | 7,800 | 128 |
| 1,024 | 7,160 | 1,758 | 7,032 | 128 |

Generated update batches were discarded. These are admission-only counts without transport, durable update I/O, delivery controls, source feedback or competition from other guards. An initial harness incorrectly began activation work repeatedly without finishing it and hit WorkLimit. The normal CDC loop finishes activation and does not start that counter on each ordinary update. Matching that loop removed the harness error without increasing any budget. Closed-loop live refusal frequency and autonomous restoration remain unmeasured.

## Build and retirement · component observations, missing service evidence

[Build selection and retirement](../../crates/rock-cli/src/native/state/lifecycle.rs) and [command routing](../../crates/rock-cli/src/native/online.rs) distinguish a requested Build, automatic tick work and explicit activation. The debug publication gate skips tick progress if ROCKSTREAM_NATIVE_FAULT is present. A manual drain success gives no automatic liveness evidence. Decision, pending retirement and physical barriers can also reject.

At 1,024 rows the guard projects 1,025 + 4 × 129 + 1,153 = 2,694. With no intervening input, the observed build and activation actually debited 1,025 each. For each of two schedules, real SlateDB batches at one cut gave 7,160 → 5,110 → 3,060 → 1,010 remaining, generations 1–3 and zero visible B keys after each activation. Build 4 failed the isolated ledger predicate. Each build needed 33 calls to run_step(false) or one run_step(true). This exercises the stepping function, without an event loop or Authority. MS-147's two-cycle calculation describes worst-case funding. It is not a hard two-intent counter. Keep the accepted profile unchanged.

A final flush left 1,010 on the writer and **1,012** on a separate verification, both below the build threshold. After close and reopen using the production OnlineSupplier scheduler, compaction and fresh verification gave **7,160** on both schedules. Restore retained 1,024 rows and generation 3, and private Build 4 selection succeeded. The prior ledger still refused. A separate control flushed every activation before the next build. That changed verified remaining from 1,012 to 1,010 with the same writer charge. This isolates the two shared flush intervals where activation and next build rewrite the same head. Phase A confirmed sequences 3 and 5. Verification-only work in the original replay was 7,511,715, 7,511,637 and 7,512,736 respectively. Restore used a separate engine. This does not measure shared recovery work, prove durable fourth activation or qualify PI-01. The store remained in memory. Losing visible B keys, reclaiming selected versions and deleting old objects are three separate observations.

## Remaining uncertainties

- **Intentional resource limits.** [Recovery accounting](../../crates/rock-cli/src/native/recovery_budget.rs) protects drain, open and cleanup independently. Count distinct selected-SST head sequences separately from the validated WAL overlap. The 128/129-head component fixture raises L0 capacity for isolation. It does not show a normal writer can reach 129. The [Gate 2 derivation](../../docs/planning/ms147.md) used 1,789,226,154 of 2B with two selected passes and cleanup. See the failed margin recheck below. A smaller observed pass cannot enlarge the limit.
- **Missing verification.** The scheduler requires at least four L0s, no active competing job and at most eight inputs including the prior sorted run. Flush, manifest selection, physical deletion and writer credit can diverge. The one-second monitor defers during pending work or acknowledgement grace, and stops on 32 compaction metadata revisions without watermark or run progress. Repeat against real foreground contention, low L0 counts, interruptions, servicing and no-service controls. The original [maintenance model](../../models/g2/maintenance.qnt) resets to one head and 1,090 versions on abstract compaction. It lacks production churn. [Lifecycle](../../models/g2/lifecycle.qnt) models worst-case reserves. [Reconstruction](../../models/g2/reconstruction.qnt) bounds cuts and crashes. These checks do not establish recurrent progress.
- **Unresolved hypotheses.** [CDC](../../crates/rock-cli/src/native/cdc.rs) imports the exported snapshot, pauses between scans, commits the snapshot and starts logical replication. Slot and coverage checks before apply plus relation decoding cannot be treated as a proof of catalog history. Existing tests exercise partial feedback, repeated ends, bounds and fixed online mapping. The between-scan pause misses the post-scan handoff. Catalog A after reconnect alone cannot distinguish A→B→A. Use the two targeted schedules in the charter. Neither input loss nor acceptance of an incompatible change is established.
- **Decision.** No confirmed production safety defect or fundamental architectural impossibility in this evidence. A writer with no credit path must eventually stop. Whether finite, fully funded supervision can repeat safely before other resources run out remains open. No claim about endless identifier or lease lifetimes.

## Phase A · guard attribution

Reproduced the original probe at `ec4d9af5a3f92beb7835d2760b72f14eeacabc9f` and repeated the MS-147 reduction under custody. [Phase A tests](../../crates/rock-cli/src/native/online/tests/ms148.rs) use real command, subscription, Authority and WAL paths on SlateDB in memory with the [test fixture](../../crates/rock-cli/src/native/db.rs). It starts fresh with the normal empty allowance, no compactor and no HTTP accounting. Extra debits isolate otherwise hard-to-reach balances. Placeholder objects isolate inventory. Neither constructs a natural service history.

- **L2, L3 · refusal explained.** [Command](../../crates/rock-cli/src/native/online.rs) checks decision (including ID, cut, parent and epoch-bound proof where required), sealed View retirement, version projection, delivery barrier or checkpoint, then pending admission. In three no-tail cycles each Build and Activate wrote 1,025 distinct WAL keys. Reading the actual files found one head and respectively 1,024 B puts or tombstones. Build 4 had a valid decision, no retiring subscriber, zero visible B keys and 1,010 remaining. The version predicate failed. A separate subsequent physical check passed. No change to database sequence, status or balance. This attributes this reproduction only. Control with enough versions and 26 versus 27 inventory objects isolated physical refusal.
- **L2 · progress control.** With the fault variable absent, 33 explicit calls to tick reached verified, then explicit activation succeeded. A View subscriber across Drop blocked the next otherwise funded Build until cancellation. The same request then succeeded and could be cancelled. This tests tick behavior without measuring scheduler fairness. Expiry at 20,000 ms, a valid age of 19,999 ms and missing time are separate [predicate controls](../../crates/rock-cli/src/native/state/lifecycle/tests.rs). Terminal commands check pending WAL funding or idle control funding and barrier, then turn expiry into cancellation. The two fixtures filling four L0s close the WAL after assertions. Initial default shutdown stalled with compaction disabled and a fifth flush requested. They cannot establish clean shutdown or sustained service.
- **L1, L2 · intake.** [Direct](../../crates/rock-cli/src/native/direct.rs) checks identity and replay before new admission. A new insert at 129 leaves 127 and the identical retry has one effect. At 128 the sequence and receipt stay unchanged. [CDC](../../crates/rock-cli/src/native/mod.rs) can stop earlier on source polling or wait on delivery turns. Pending physical then extension checks precede possible cancellation. Ordinary intake requires 129 then the barrier. Source recheck, apply, commit, applicable checkpoint, authority, expiry and delivery time checks precede feedback. [Subscription](../../crates/rock-cli/src/native/subscription.rs) checks changed requests for one control credit before the barrier and commit. A private mutation on error cannot authorize a reply. Existing [delivery controls](../../crates/rock-cli/src/native/online/tests/delivery.rs) exercise grace, retained lag three and fourth-successor expiry. [CDC controls](../../crates/rock-cli/src/native/cdc.rs) cover slot loss, mapping, transaction bounds and partial feedback. No live attribution of a missing acknowledgement.
- **L3, L4 · terminal reserves.** Build at 2,694 succeeds, 2,693 refuses. Wrong-epoch activation refuses until verification at the current epoch. Drop at one succeeds, zero refuses. Pending recovery checks physical and version funding, cancelling on expiry or shortage. At tails zero and four with 1,024 snapshot rows the exact 1,669 and 1,153 keep the intent. One less cancels at a cost of 1,025. On the funded four-tail branch the fifth input and inline cancellation write 1,028 distinct keys together, leaving 125. This invokes recover on pending state and commits input directly after testing its predicates. It does not launch a fresh worker.
- **L3 · selection.** [Transcript](component.txt) rows prefixed `sst` list non-owner count, sorted head sequences, then B puts and tombstones indexed by sequence starting at one. The flushed fixtures have no additional non-overlapping WAL records. Shared flush retained heads 1, 2, 4, 6, 7. Separate flush retained 1 through 7. Both kept 3,072 B values and 3,072 tombstones. The 7,180 versus 7,182 records explain the entire two-version difference. After compaction both retained 1,032 records including head 7 alone. Fresh verification had 7,160 available. No refund occurred on the prior ledger.
- **L4 · hard limits.** [Probe](probe.rs) isolates 8,192 selected versions (1,032 + 6,150 + 30 × 33 + 20) then one Drop, and independently 128 heads (seed + 127 rewrites) then one rewrite. Verification accepts exact and rejects the extra with `unsupported recovery history` and `selected head capacity` respectively. These bypass writer admission and allow 256 L0s in test storage only. They do not demonstrate reachability. [Tail tests](../../crates/rock-cli/src/native/recovery_tail.rs) accept 64 ordinary files, reject 65 ordinary, verify additions through 65/66/67/68 with the corresponding fences and owners, then reject 69. The historical two-pass margin fails the current recheck (below). Spending one beyond 2B fails. [Budget tests](../../crates/rock-cli/src/native/recovery_budget.rs) check Low tail transitions, exact and one-short ID domains, failed deletion debt and cleanup isolation. These are accounting and replay cases, without a combined near-limit live recovery.
- **L1, L5 · profile controls.** [Original tests](../../crates/rock-cli/src/native/online/tests/ms147.rs) check 1,024/1,025 rows, 32/33 orders, 65,536/65,537 bytes, corrupt seed, missing B key, cold drain, selectors and Legacy/MS-146 isolation. Probe checks 16/17 Sales groups and 31/32 orders in one region, with respective errors `sales output capacity` and `invalid delivery output`. Keep the [v11 codec](../../crates/rock-meta/src/durable.rs), default-off replacement and paused MS-200 unchanged.
- **L6 · interpretation.** The [reduced lifetime model](../../models/g2/README.md#ms-148-fixed-size-lifetime) covers a scheduled return or an explicit limit and four mutants. Its protected predecessor, service availability and renewal of funding at verified opens are assumptions to challenge. Two returns in the model and one merge per Rust fixture leave recurrent progress unknown. The cumulative writer limit is a confirmed prototype limitation under an intentional resource ceiling. No demonstrated production safety defect or architectural impossibility.

## Recovery work discrepancy · stop on the historical margin

**[Contract correction gate](supervision.md) · BLOCKED.** The last Low opportunity and the one-short control distinguish admission before fencing from exhaustion during restore. Preserve the historical reconciliation below.

**[Reconciliation gate and proposed charter](recovery.md) · BLOCKED.** A second interruption distinguishes per-command from cumulative recovery funding. The following records the earlier Phase A finding.

The recheck **failed** at 1,789,226,154. Keep that [Gate 2 result](../ms147/boundary-probes.md) scoped to [its original helper](https://github.com/trickle-labs/rockstream2/blob/0e226d530448ed3d2d6e8bda16ec92b725032822/crates/rock-cli/src/native/recovery_tail.rs#L1653-L1715). [Implementation #769](https://github.com/trickle-labs/rockstream2/pull/769) and [the MS-147 record](https://github.com/trickle-labs/rockstream2/issues/765#issuecomment-8079680085) already report the larger construction. No production code changed since acceptance.

| One shared counter | Gate 2 | Implemented profile probe |
| --- | ---: | ---: |
| Surviving head term per selected pass | 296,246,528 | 337,649,920 |
| Lifecycle reconstruction | 286,531,584 | 286,531,584 |
| Cleanup term | 21,483,704 | 22,610,918 |
| Total including two passes, restore, activation and terminal turn | 1,789,226,154 | 1,897,335,548 |
| Arithmetic remainder under 2B | 210,773,846 | 102,664,452 |

The old probe used legacy record and head costs and the non-direct delivery path. The new one uses the wider MS-147 batch and map bounds, direct receipt, seed check and [format-specific activation including cleanup](../../crates/rock-cli/src/native/state/lifecycle.rs). Each selected pass grew from 517,012,467 to 560,488,435. The head difference is 128 × (1,185 × 44 × 9 − 771 × 33 × 9 + 64 × 11 × 25 + 65,536 + 5 × 11) and other records add 8,192 × 23 × 11. Add the seed check (1,454,080), restore delta (2,326,500), cleanup delta (1,127,214) and net activation delta (25,236,288 − 8,986,624) once each to the two pass differences.

Run `cargo test --locked --offline -p rock-cli --bin rockstream ms147_gate2_worst_recovery_work_probe -- --nocapture` and the `ms148_recovery_distinguishes` filter. The latter retains the failed historical budget as a negative control. It checks the #769 construction at exact and one short, then rejects an additional 210,773,846 on the same 2B counter without spending the remaining 102,664,452. The reported residual is after cleanup.

**L3/L4 and dependent L6 remain blocked for a positive recovery-margin claim.** The 108,109,394 difference is an evidence mismatch. Neither figure proves the maximum over reachable histories. In particular, [record charging](../../crates/rock-cli/src/native/recovery_tail.rs) charges a sequence-one seed when encountered and accounts WAL rows before overlap resolution. The synthetic helper adds the seed term once across two passes. Before relying on any retry funding, reconcile selected, overlapping WAL, repeated seed, retry and cleanup on a single counter at a reachable cut. Compare an otherwise identical no-overlap control. Require exact restoration and a funded next update or retain the refusal. Escalate any necessary contract decision. Do not substitute the smaller measured remainder for the charter's check, relax 2B, add a reset or reinterpret MS-147 acceptance.

## Component replay

Use a fresh disposable worktree at the Phase A revision. No credentials or live fixture needed. Run the compiled regressions with the fault variable absent. The extra diagnostic appends to a private test module only for the duration of that command. Preserve the log even on failure.

```sh
set -eu
unset ROCKSTREAM_NATIVE_FAULT
cargo test --locked --offline -p rock-cli --bin rockstream -- --test-threads=1
cargo test --locked --offline -p rock-cli --bin rockstream --features test-publication-gate -- --test-threads=1
cargo test --locked --offline -p rock-meta --lib durable
python3 -B -m unittest discover -s scripts -p 'native_*_tests.py'
python3 -B -m unittest discover -s evidence/ms147 -p test_report.py
python3 -B -m unittest discover -s evidence/ms148 -p test_report.py
python3 -B evidence/ms148/report.py <evidence/ms148/component.txt
out=$(mktemp)
echo "$out"
(
    target=crates/rock-cli/src/native/online/tests/ms147.rs
    git diff --exit-code HEAD -- "$target"
    trap 'git show "HEAD:$target" > "$target"' EXIT
    cat evidence/ms148/probe.rs >> "$target"
    cargo test --locked --offline -p rock-cli --bin rockstream 'native::online::tests::ms147::ms148_' \
        -- --nocapture --test-threads=1 > "$out" 2>&1
)
grep -F 'test result: ok. 3 passed' "$out"
sed -n '/^test .*ms148_lifetime_component_probe \.\.\. data /,/^component complete$/p' "$out" |
    sed '1s/^.*\.\.\. data /data /' | python3 -B evidence/ms148/report.py
```

[Reducer](report.py) derives the fixed schedule, balances and selected counts independently. [Tests](test_report.py) pin the captured transcript digest and reject omissions, duplicates, reordering, invented admission, early credit, altered survivors and out-of-bounds work. Verification-only work depends on encoded sizes. The reducer bounds this telemetry without independently reproducing all charges. Test success and raw-log custody are also required. This reducer cannot validate a live trace. Preserve the original [MS-147 evidence and replay controls](../ms147/README.md) separately.

## Preflight · no live launch

Run from repository root. Screen prefix cost using the largest non-work request count and largest work count of the seven reference cases, scaling only work by offers and adding 25% to the total. This is a sensitivity estimate for a similar schedule. It cannot fund an arm. The ordinary three-window exclusion is a separate lower bound from one admission listing and WAL PUT per commit.

```sh
PYTHONPATH=scripts python3 -B - <<'PY'
import json
from pathlib import Path
import native_silo as silo
from native_ms147_diagnostic import ms147_preflight
assert ms147_preflight()['online_versions_cap'] == 8192
assert (silo.PRODUCT_LIMIT, silo.CONTROL_LIMIT, silo.CLEANUP_RESERVE) == (8072, 120, 32)
cases = json.loads(Path('evidence/ms147/report.json').read_text())['cases'].values()
assert len(cases) == 7 and all(c['offered_transactions'] == 12 for c in cases)
base = max(c['total_proxy_requests'] - c['work_proxy_requests'] for c in cases)
work = max(c['work_proxy_requests'] for c in cases)
for n in (12, 32, 96):
    print(n, (5 * (12 * base + n * work) + 47) // 48)
for rows in (4, 5):
    minimum = 2 * ((3 * 8192 + rows - 1) // rows)
    assert minimum > silo.PRODUCT_LIMIT
    print(rows, minimum)
PY
```

The prefix estimates are 5,539 / 7,454 / 13,580 requests for 12 / 32 / 96 offers. Hold 96 at this projection. At four or at most five data rows per ordinary change the long arm needs at least 12,288 or 9,832 product requests respectively. Both exceed 8,072 before service. Stop that live arm. Do not split a lineage or reset counters. Different workloads require separate estimates.

Before any future launch require new authority and a reviewed schedule and reducer for that exact fixture. Keep these gates closed until the following are funded and observable.

1. Use [fixture custody](../../scripts/native_lifecycle_fixture.py), exclusive daemon lock, pinned image and PostgreSQL identities, clean binary and source digest, fresh bucket and private key directory per history. Budget [all requests and mutations](../../scripts/native_silo.py) including setup, inspections, failed operations, collection and teardown. Cap product at 8,072, non-cleanup control at 88, cleanup at 32, mutations at 8,192 events / 4 MiB. Apply the [worker and scenario limits](../../scripts/check-native-replacement.py) of 20 and 180 s, plus all smaller charter deadlines and disk, trace, RSS and 48 fixture-hour limits. Require a priced pilot including teardown before expansion. No fitted cost for new barrier, long component or interruption schedules yet.
2. Independently observe exclusion and I/O quiescence. [Reference restart](../../scripts/native_ms145_diagnostic.py) uses inspect-stale (it can advance the epoch), validates the cut, drains outstanding work, calls drain_process for the expected Low continuation with ready tail 896, waits 1.2 s and resumes. That tail applies to the reference only. Recompute legal grants each time. [Settlement](../../scripts/native_ms140_costs.py) invokes [maintain and up to nine half-second collection polls](../../scripts/native_lifecycle_costs.py) within the collection budget. Reconcile physical deletion, reader protection and the entire inventory below 18 objects and 3.25 MiB.
3. Stop on missing source barriers, unverified custody, ambiguous refusal, deadline or projected overrun. Preserve failed attempts. Require independent SQL and sink oracles, acknowledgements ordered after durable cuts, a complete mutation log, verified resource release and teardown. Reject missing, duplicated, reordered or truncated events and forged success. On uncertain cleanup retain fixture identity for reconciliation and stop before starting another. Phase B must resolve the post-scan and stream-start barriers. No new process hook or live result here.
