# G2 publication and join checks

G2 pins the temporary package `@rockstream/quint-compat` 0.35.1-rockstream.2,
built from official Quint v0.35.1 source commit
`c61f2fe6b42eec930d917571e38c8efed1e55250`. Its only runtime compatibility
changes use the tar 8 extraction API and pin tar 8.2.3; the upstream strict
archive extraction, SHA-256 verification, atomic installation, errors and
cleanup remain in place. The source patch, reproducible build inputs and
artifact checksum are recorded in
[dependency maintenance](../../docs/development/dependency-maintenance.md).
Use Node 22.24.0 or later. The package retains Quint's Apache 2.0 license,
upstream attribution and license file.

The [formal workflow](../../.github/workflows/formal.yml) runs the proof
and fixture checks on full-scope PRs, pushes to main, manual dispatch and
reruns. An initial PR attempt may omit them only under the reviewed
[docs-only selector](../../DEVELOPMENT.md#4-ci-implementation).
It runs in parallel with Fast, which exercises the Rust replay on full scope.
The workflow uses a
read-only token, locked npm dependencies with install scripts disabled and a
checksum-pinned Apalache archive. It does not change branch protection.

For local checks use the repository Rust toolchain, Python 3, Node, npm
and Java 21. Run from the repository root.

```sh
npm ci --prefix models/g2 --ignore-scripts --no-audit --no-fund
export PATH="$PWD/models/g2/node_modules/.bin:$PATH"
models/g2/check.sh --proofs-only
# To include both Rust suites
cargo fetch --locked
models/g2/check.sh
```

The runner verifies the pinned [Apalache 0.63.0](https://github.com/apalache-mc/apalache/releases/tag/v0.63.0)
archive SHA-256 before extracting it with the system `tar`; each proof names
this version explicitly because Quint's default remains 0.62.4. This release
corrects TLA+ pretty-printer precedence for `SUBSET`, `UNION` and `DOMAIN`.
G0 Quint entrypoints retain their 0.62.4 default; the shared cache installer
accepts only these two checksum-pinned versions. The check stops before Quint
runs if the download or hash check fails. The compatibility package also tests
valid cold-cache extraction, corrupt archives, checksum rejection and cleanup.
The verified cache is under `QUINT_HOME` (defaulting to
the user cache). Use a clean local endpoint (port 8822) and check the reported
backend version.

## MS-105 native commit and handoff

[Native Quint](native.qnt) starts at a healthy parent with fixed source and
catalog, one serialized owner, one outstanding WAL create and one reader.
Apalache checks safety through 14 transitions, enough for three remote
selections when uninterrupted. The directed runs also cover longer schedules.
Cut numbers are relative transaction ordinals. The coupled projections fail at
2 and must stay at 1 when the offending input reverses at 3.

| Action | Production boundary and observation |
| --- | --- |
| queue, submit, upload, remote, confirm | [State::apply](../../crates/rock-cli/src/native/state.rs) builds one batch. [Authority::commit](../../crates/rock-cli/src/native/db.rs) writes, flushes and waits for the exact handle. The complete remote create selects the cut, receipt and group outcomes. Only confirmation allows new reads and feedback. |
| ack, duplicate | [Source](../../crates/rock-cli/src/native/cdc.rs) replies through the confirmed end even with queued input. An exact boundary retry leaves the sequence unchanged. |
| stop, absent, reopen, flush, collect | [Process startup](../../crates/rock-cli/src/native/mod.rs) requires confirmed exclusion and the local bind. Outstanding work must settle before epoch acquisition and restore. A durable owner write and memtable flush advance replay even without input. Collection models successful deletion of the newest eligible fence. |
| begin, expire, compact | The same loop copies both bounded group results at selection. The oldest protected cut includes that copy until release. Frozen results remain part of current state even after old versions disappear. |

[The projector](native.py) extracts feedback at death, confirmed head on
reopen and feedback after resume from three ITF witnesses. Formal checks
regenerate [the fixture](native.traces). The separate [process replay](../../scripts/check-native.py)
maps 0 and 1 to the parent and UPDATE end LSNs for the pending, before and
after kills, retaining independent PostgreSQL checks. Additional model controls
require violations for early feedback, speculative reads, a torn batch, erased
failure, duplicate effect, lost pin, premature fence GC and a delayed create
succeeding after takeover and fence deletion.

Assume accurate object discovery, atomic conditional creates, contiguous
delivery, valid identity and receipt checks, complete recovery and genuine
supervisor exclusion. The model abstracts physical files, failed opens,
budgets, SQL and wire details. It checks safety within the bound only.
Progress depends on successful exclusion, storage and source availability,
capacity and eventual cleanup. The process tests exercise those boundaries
separately.

## MS-110 proposed replacement and maintenance

The [MS-110 proposal](../../docs/design/consistency-and-storage.md#explicit-source-replacement-ms-110-proposal)
extends the fixed-lineage model above. [The runner](check.sh) checks
directed cases and samples 1,000 histories of at most 20 steps per model
with Quint's TypeScript backend and seed 557. These are sampled checks.
Neither exhaustive exploration nor implementation conformance is claimed.

| Model | Bound and required observation |
| --- | --- |
| [Replacement](replacement.qnt) | One domain at A, one healthy and one frozen group, up to two explicit requests, one selected seed S and one subsequent complete transaction C. A and S use the same numeric position. Each grant represents a fresh identity and an approved immutable payload. |
| [Maintenance](maintenance.qnt) | Start at 64 replay files with a certified input represented by 7. Two stock opens can leave 67 or 68 files. The pending owner create still counts after death. Only a verified drain can move the replay watermark without appending another file at that limit. |

For replacement, map build and submit to the operator and source checks.
The remote batch selects the binding, gap, images and both outcomes.
A pending create can complete after death. Resolve only after settlement,
including the absent case requiring a fresh request. Compare exact receipts,
confirmation and feedback separately. Controls change the request or input
independently, bypass incarnation checks, corrupt either group's lineage,
erase the gap, expose an unconfirmed selection or omit or duplicate C.

For maintenance, map reopen to an epoch and fence with one owner write
in flight. After exclusion, drain verifies the previous epoch and certified
input, advances the manifest epoch and flushes an owner marker without new
WAL. Close includes drained readback before returning to stopped. Require
ordinary reopen after both 67 and 68, including an interrupted drain. Controls
admit a late create, exceed the reserve, append during drain or retain a stale
owner. A zero replay count models a watermark advance, never physical deletion.

The models assume exclusive custody, accurate inventory, bounded admission,
atomic native durability and complete recovery. Snapshot handoff, SQL, actual
WAL contents, partial flushes, cleanup and resource consumption require
separate evidence. Progress requires successful exclusion, storage and capacity.
[MS-110](https://github.com/trickle-labs/rockstream2/issues/713) still requires
production trace replay and the real PostgreSQL and Silo process cases.

## MS-120 lifecycle proposal

[The lifecycle model](lifecycle.qnt) is a bounded safety model for the
[authorized MS-120 slice](../../docs/design/consistency-and-storage.md#online-view-lifecycle-ms-120).
`check.sh` runs its directed witnesses and 1,000 TypeScript-backend samples of
at most 20 steps with seed 557. The witnesses cover a pinned build cut and one
retained transaction, cancellation in the source commit that exceeds retention,
equal-result source advancement invalidating verification, restart under a new
owner, stale-worker rejection, lost activation reply and idempotent outcome
readback, drop/recreation with non-reused operation generations, reader-copy
protection, and the terminal capacity reserve.

| Model action / witness | Guard obligation for production and independent replay |
| --- | --- |
| `admit`, `buildPinTest` | Require the next installation-scoped operation, exact active parent, invisible candidate, pinned start cut and a funded fixed reservation before growth. |
| `sourceCommit`, `retentionTest` | Retain the complete ordered transaction and exact continuation while within the suffix bound; atomically record cancellation with the source commit when it would exceed retention. |
| `verify`, `equalRowsStaleTest` | Bind verification to owner, operation, catalog parent, source incarnation/sequence/end/receipt, plan, result and continuation. Recheck under serialization; any head advance invalidates proof even when rows compare equal. |
| `restart`, `restartOwnerTest` | Recover the same intent, reservation and retained suffix from authority, replay from S, discard volatile progress/proof and reject old-owner steps. |
| `cancel`, `cancelTest`, `missingTerminalReserveTest` | Persist one terminal outcome, remove only build protection and retain the admitted active generation. Admission/extension must preserve enough capacity for cancellation. |
| `activate`, `lostReplyTest`, `duplicateTerminalTest` | Select once, make reply visible only after durable selection, and resolve a lost reply from the retained outcome without a second effect. |
| `drop`, `beginRead`, `collect`, `dropProtectionTest` | Require expected active identity and no build; bar new references atomically while copied readers retain exact generation/cut/rows until release. |
| Mutation traces | `staleEqualBypass`, `staleOwnerBypass`, `retentionGap`, `missingTerminalReserve`, `lateCompletion`, `duplicateTerminal`, `dropPinned`, `earlyActivation`, and `wrongParentBypass` each remove a guard and must violate `safe`. |

The abstraction has one source incarnation, one active generation, one pending
build, one reader, a one-transaction retained suffix, one pending terminal
reservation and small deterministic counters. Object slots stand for aggregate
capacity only. It assumes complete ordered source commits, atomic durable head
updates, correct identity checks, genuine owner exclusion, and durable
outcome/readback. It does not model SQL evaluation, partial object writes,
SlateDB/WAL behavior, real resource bytes or rates, multiple readers/groups,
source acknowledgement timing, clock uncertainty, or runtime implementation
refinement. A passing bounded model is not implementation conformance or an
unbounded proof; actual PostgreSQL/Silo faults and replay against production
guards remain required by #737.

## MS-140 resumable application proposal

[The bounded delivery model](delivery.qnt) exercises the proposed continuation
contract in [MS-140](../../docs/planning/ms140.md). It is independent of the
native commit and lifecycle models above and leaves their root protocol
unchanged. Its publication action selects both group members together; the
second member is unchanged but still contributes an empty frame. Delivery
operations change only slot, cursor, authorization, pin and retention state.

The finite abstraction has one installation, one two-member target, one client
slot, one independently held read pin and positions 0 through 5. It bounds
unacknowledged delivery at three positions. The abstract tick models checked
lease age and expiry at equality. It does not model bytes, SQL, cursor encoding,
multiple subscribers, physical storage, the production Rust guards, or actual
crash/provider behavior. Directed witnesses and sampled traces are not
implementation conformance or an unbounded proof.

| Trace | Schedule and expected observation |
| --- | --- |
| `deliveryTest` | Register at S, acknowledge the snapshot, select one complete group version, receive both member frames and the end marker, then acknowledge the envelope. |
| `responsiveLagTest` | Apply A with its acknowledgement pending; selection of B resolves that acknowledgement first. The client remains protected through three subsequent unacknowledged positions. |
| `disconnectedExpiryTest` | Leave the slot at S and select four successors; the slot expires in the same selection that exceeds lag three. |
| `lostReplyReplayTest` | Commit an acknowledgement, lose its reply and retry its exact identity; the cursor advances once. |
| `restartReplayTest` | Restart after member A was handed off, then replay the same immediate envelope from the last acknowledged boundary. |
| `expiryRenewalRaceTest` | Renew before expiry, reach the renewed deadline and verify expiry wins at equality; a late renewal cannot revive the slot. |
| `cancelDuringDeliveryTest` | Cancel after a partial member frame, clear the in-flight unit, then register a new generation. |
| `generationRestartTest` | Restart the owner, cancel and register again; a request from the prior slot generation is rejected without moving the cursor. |
| `pinCollectionTest` | Cancel the subscription while an independent read pin remains, then collect only after that pin releases. |
| `registerAtNonzeroCutTest` | Register from S=3 with no acknowledged cursor yet; protect S until the snapshot acknowledgement. |
| `appliedAckRestartReplayTest` | Restart after the client applied an envelope but before server acknowledgement; replay from the durable cursor and apply the same identity once. |

The nonzero-cut witness also asserts that the old cursor-only lag predicate is
false at S=3 while the slot-cut predicate remains safe. The applied-ack restart
witness fails if restart keeps a volatile ready acknowledgement after clearing
its frame; it requires replay from the unchanged cursor.

The five deliberately broken guards each have a required counterexample:

| Control | Removed guard |
| --- | --- |
| `earlyReleaseTest` | Release slot protection while the slot remains active. |
| `missingHistoryTest` | Lose a required history position while its slot protection remains live. |
| `partialGroupAckTest` | Advance the cursor after one member without acknowledging the complete group envelope. |
| `staleAuthorizationTest` | Release a frame after the bound authorization revision changes. |
| `prematureVisibilityTest` | Select a result head after only one group member is staged. |

Regenerate named witnesses locally with the pinned Quint package:

```sh
./models/g2/node_modules/.bin/quint test models/g2/delivery.qnt \
  --backend typescript --seed 557 --out-itf '/tmp/delivery-{test}.json'
./models/g2/node_modules/.bin/quint run models/g2/delivery.qnt \
  --backend typescript --invariant safe --max-samples 1000 --max-steps 20 --seed 557
```

The check runner also requires all generated witness files and samples 1,000
histories of at most 20 steps, matching the adjacent lifecycle checks. The
trace schedules distinguish resumable delivery, expiry, replay and collection
behavior; they do not establish the missing production implementation or any
MS-140/G3a qualification.

## MS-146 reconstruction pilot (proposed)

[MS-145](../../docs/planning/ms145.md) recommended investigating affected-key
persistence. This pilot specifies a comparison for that investigation. It
does not select a format, authorize MS-146 or change an accepted profile.

[reconstruction.qnt](reconstruction.qnt) checks one fixed history over three
keys. Zero means absence. A and B represent one group and C another, with
both healthy. Insert A=1 and B=2, insert C=3, increment A and delete B,
delete A and update C=1, then reinsert A=1 and B=3. At each cut the model
compares a dirty-key overlay to independently enumerated full images.
The [projector](reconstruction.py) also replays a separate ordered list of
edits from empty for every directed observation. The [fixture](reconstruction.traces)
records event, committed cut, acknowledged cut and durable A, B, C.

| Boundary | Check |
| --- | --- |
| prepare → commit | Model the single [ADR 0024](../../docs/adr/0024-object-native-commit.md) batch as the linearization point. Untouched keys survive and every affected key changes together (INV-01–03). |
| confirm → ack | Only a ready image at the confirmed cut may advance source feedback. A retry of the last committed identity has no additional effect (INV-02, INV-05). |
| crash → recover | Clear local images. A successor reconstructs from the durable image alone (PI-01). A pre-commit stop resolves absent and a lost response after commit resolves present. |
| handoff | Assume the native model's drain and exclusion conditions. One successor may take over. A stale attempt cannot publish across the handoff (INV-04). |

The formal lane runs three directed schedules (full reopen, lost reply,
aborted write and stale retry), checks the projected traces and uses Apalache
to check normal interleavings through 12 transitions. The full directed
history takes 18 transitions. For the longer symbolic check, run from this
directory with the locked Quint and the repository's verified Apalache cache:

```sh
quint verify reconstruction.qnt --invariant safe --max-steps 18 --apalache-version 0.63.0
```

Eight separate controls must violate their intended predicates: missing
dirty key, omitted deletion, lost untouched keys, feedback before durability or before
confirmation, duplicate effect, stale publication with correct rows, and reopen from
discarded local state. These actions are excluded from normal exploration.
The abstraction assumes atomic storage and reads an already materialized
remote image. It cannot establish SQL semantics, native exclusion, physical
durability, compaction safety, bounded resource use or Rust conformance.

### Proposed acceptance evidence for affected-key persistence

Before accepting a candidate, map each event to the real Rust guard and
commit boundary. Replay the three schedules against the candidate using
fresh processes and empty local storage on reopen. Compare the warm result,
remote-only reopen and independent full replay at the same cut, including
receipts and feedback. Compare supported SQL results to PostgreSQL at
matching transaction boundaries. Include deletion and reinsert, ambiguous
completion, a stale predecessor and any reclamation that can affect reopen.
Retain minimized failing histories. Reject any mismatch or dependence on
local state, regardless of write savings. Measure warm write bytes and cold
reconstruction work separately against the accepted baseline and resource
limits. These implementation checks remain open until a candidate exists.

## MS-147 larger-state extensions

Per [docs/planning/ms147.md](../../docs/planning/ms147.md#81-formal-and-deterministic),
MS-147 extends the three owning bounded models rather than introducing a
duplicate specification:

| Model | MS-147 state & safety extensions | Directed witnesses & negative controls |
| --- | --- | --- |
| [reconstruction.qnt](reconstruction.qnt) | Compact sequence-1 `SeedReceipt` (`seedPresent`, `seedCount`, `seedBytes`, `seedDigest`), sequence-1-only digest lifetime (`seedLifetime`), head compaction (`compacted`) with Layer-3 final-keyspace validation, and format isolation (`format == 147`). | Positive: `seedAndFirstUpdateTest`, `seedLostBeforeTest`, `seedLostAfterTest`, `compactedHeadTest`. Negative (`not(safe)`): `seedMissingKeyTest`, `seedExtraKeyTest`, `seedSwappedKeyTest`, `seedDigestMismatchTest`, `seedCountMismatchTest`, `seedBytesMismatchTest`, `seedRetainedSeq2Test`, `wrongFormatTest`. |
| [lifecycle.qnt](lifecycle.qnt) | Keyed `b'B'` snapshot pairing (`bCount`, `bOp`, `bCorrupt`), `Plan::Indexed` lock (`indexedLocked`, `plan == 1`), conservative `ONLINE_VERSIONS = 8192` version-debt ledger (`seedVersions = 1090`, `fullCycleVersions = 2694`, `bControlVersions = 1025`, `ordinaryDataVersions = 129`, `inlineCancelVersions = 1153`), and verified compaction reopen (`compactReopen`). | Positive: `versionDebtRefusalTest` (two cycles `6478 <= 8192`, third `9172 > 8192` refused), `forcedCompactionContinuationTest`. Negative (`not(safe)`): `missingBKeyTest`, `extraBKeyTest`, `corruptBKeyTest`, `versionOverflowBypassTest`, `indexedPlanDowngradeTest`. |
| [maintenance.qnt](maintenance.qnt) | Surviving online head bound (`heads <= 128`), online version ceiling (`versions <= 8192`), 2B recovery work budget (`workUsed <= 2000` in millions with `cleanupWork = 100` reserve), and forced compaction (`compact`). | Positive: `exactBoundaryDrainTest` (`heads == 128`, `versions == 8192`, `workUsed == 2000`), `cleanupReserveRefusalTest`. Negative (`not(safe)`): `survivingHeadsOverflowTest` (`129`), `versionsOverflowTest` (`8193`), `recoveryWorkOverflowTest` (`2001`). |

`models/g2/check.sh` requires every new witness and negative control ITF,
preserves `reconstruction.traces` projection compatibility, runs Apalache
0.63.0 bounded verification on `reconstruction.qnt` (`--max-steps 12`), and
runs 1,000 TypeScript-backend invariant samples of up to 20 steps on
`lifecycle.qnt` and `maintenance.qnt`. As with all bounded Quint models,
passing checks do not replace real PostgreSQL/Silo execution or Rust
conformance tests.

## MS-148 recovery admission proposal

The `lowRecovery` module in [maintenance.qnt](maintenance.qnt) uses [measured Low/709 prices](../../evidence/ms148/supervision.md#model-correspondence). It models two prepaid dispatches, suspension, a separately authorized final attempt and refusal before fencing. The original Rust one-short witness in [the supervision investigation](../../evidence/ms148/supervision.md#discriminator) consumed the last fence. Run [check.sh](check.sh) for nine Low and cumulative controls, one separate [Q10 prefix and funding projection](../../evidence/ms148/prefix.md), 1,000 seed-557 Low samples and Apalache bounded safety through 14 steps. This diagnostic abstraction leaves the historical modules intact and provides no global work or progress guarantee.

## MS-148 private reconstruction

[check.sh](check.sh) also requires nine `privateBuild`
schedules from [maintenance.qnt](maintenance.qnt), 1,000 TypeScript samples
at seed 557 and Apalache safety checks through 16 steps.

* `privateBuild.copy` visits intervals of the immutable C-then-O keyspace
  from the end, at most 32 images per turn. This models active
  `restore_view` and the initial snapshot in pending `progress_with_profile`
  in [lifecycle.rs](../../crates/rock-cli/src/native/state/lifecycle.rs).
  It tracks the distinct Q10 regions or one Anti region's multiplicity
  demanded at each endpoint, including rejected turns. The old direction
  fits 63 Q10 customers with one NULL order and fails at 64. For Anti,
  matching customers 1–32 removes 16 contributions from each region.
  Customer-first demands 48 at B before suppression. Order-first needs
  32, or a genuine 33 for 65 customers, which must prevent installation.
  Interrupted private work is discarded. Only pending copy applies the
  chronological replacements 2→3→4 after the snapshot. Reversed and
  incomplete tails violate the checked image even with equal output.
  This abstracts selected images, independent verification and installation.
  See the [Rust histories](../../crates/rock-cli/src/native/online/tests/ms148_recovery.rs)
  for actual playback and distinguishing updates.

## MS-148 fixed-size lifetime

The `lifetime` module in [maintenance.qnt](maintenance.qnt) checks the
[Phase A](../../docs/planning/ms148.md#measurement-and-proof) projection
separately from the existing drain model. One hot key starts with one
protected version. Two serialized foreground writes use the entire reduced
allowance. Each episode has one cleanup unit and at most one merge job.
No pending lifecycle intent enters this schedule.

| Transition | Correspondence and limit |
| --- | --- |
| `debit`, `start` | [Authority](../../crates/rock-cli/src/native/db.rs) charges the writer before each write. Here both writes succeed. A shared flush can coalesce the intermediate version. The charge remains even when fewer records survive. |
| `interrupt`, `reconcile` | One interrupted output leaves I/O outstanding. Assume exclusion and eventual resolution before continuing the job. Compare `staleCreateTest` above and [reconstruction](reconstruction.qnt) `lostTest` for uncertain writes. |
| `expire`, `selectMerge`, `collect` | Keep the predecessor until release, select the latest version, then spend cleanup on obsolete objects. Compare [delivery](delivery.qnt) `pinCollectionTest` and [lifecycle](lifecycle.qnt) `dropProtectionTest`. A logical pin here represents a retention obligation. Physical key identity, copied readers and expiry clocks are abstracted. |
| `verifiedOpen`, `noService` | A fresh [verified ledger](../../crates/rock-cli/src/native/recovery_tail.rs) counts surviving versions above the baseline. Compare `forcedCompactionContinuationTest` in lifecycle. `lowL0Test` keeps all three versions when no merge is available and reports the limit. |

With one outstanding offer, fair enabled service, eligible release, successful
bounded I/O and no owner conflict, omit idle time. The checked rank decreases
on each scheduled step until verified reopen. A successful episode takes seven
steps, or nine with interruption and reconciliation. Only reopen resets rank
and consumes one of three modeled episodes. The only self-loops are the
reported limit with debt and the end of the horizon. `returnsTest` witnesses
two funded returns and a fifth write. Four mutations respectively refund at
flush, discard a protected row, lose cleanup funding and spend a service turn
without advancing the job. Each must violate `safe`.

Run `models/g2/check.sh --proofs-only` with the pinned tools above. It requires
all six witnesses, samples 1,000 traces with seed 557 and checks safety with
Apalache through 27 steps. To retain the traces, run

```sh
traces=$(mktemp -d)
quint test models/g2/maintenance.qnt --main lifetime --backend typescript \
    --seed 557 --out-itf "$traces/lifetime-{test}.json"
```

For manual Rust correspondence, the [command test](../../crates/rock-cli/src/native/online/tests/ms148.rs)
`command_charges_actual_build_and_retirement_until_fourth_refusal` checks
actual debits, disappearance of B keys and the fourth refusal. The
[component probe](../../evidence/ms148/probe.rs) `ms148_lifetime_component_probe`
compares shared and separate flushes and one compaction with fresh verification
per build fixture. Its ordinary updates exercise admission only.
The [MS-147 tests](../../crates/rock-cli/src/native/online/tests/ms147.rs)
cover the original head and recovery limits. Repeated funded returns in Rust,
physical settlement, grant and identifier exhaustion and general liveness
remain outside this bounded check.

## M2 publication

[ADR 0004](../../docs/adr/0004-arrangement-storage.md) selects a durable
reservation before staging. The [G0.3 probe](../g0/protocol.qnt) retains
its historical namespace, receipt and GC cases. Use [pending.qnt](pending.qnt)
for this slice of the selected protocol.

The model tracks one active default group, one pending slot, one cached
writer and the current authority. Scope, plan, schema and membership are
fixed. The initial upper of −1 denotes no publication. Cut zero has no
parent. Each subsequent publication selects exactly the next accepted cut.
One input transaction can be outstanding. The first acceptance combines
successful client registration and acceptance (two revision advances).
Takeover preserves the reservation and can leave a writer holding a stale
CAS version. For fixed content, cut and staging generation identify a key.

The selecting revision represents a unique publication ID. At selection
the model records the previous head and upper independently of the proposed
parent and target. Safety requires exact predecessor identity, increasing
head IDs, unit cut advances, no publication beyond input and one effect per
cut. These local obligations compose across arbitrarily many cuts with
mathematical integer counters. The model summarizes the prefix by its head.
It assumes retained receipts and immutable earlier bytes. Retry is a
stuttering step on the root. The Rust replay checks the actual prefix,
including a first-receipt retry after two later commits and takeover.

The inductive assertion strengthens `safety` with state domains, the relation
between the writer's base revision and authority, the original reservation,
the committed effect count and the meaning of an outstanding lost response.
Apalache checks initiation, one arbitrary step from that assertion and
implication of safety. This covers arbitrary execution lengths in the stated
domain. The negative runs deliberately fork the chain, skip a cut,
bypass the CAS, skip byte verification,
replace the pending or published key, count a second effect or mishandle
a failed reread (false success or continued use). Each must reach a safety violation.

| Model action | [Metadata implementation](../../crates/rock-meta/src/durable.rs) | Observable result |
| --- | --- | --- |
| accept | `register_generation`, `accept` | A complete W1-G transaction advances input and leaves the published chain intact. |
| reserve, recover | `reserve_group_publication`, `same_publication_content` | First successful root CAS protects a key without advancing visibility. A match reuses it. A different descriptor conflicts. |
| reopen | `open_with_replay`, `advance_fence` | A higher generation takes over. The staging key retains its original generation. |
| stage | [runtime staging](../../crates/rock-runtime/src/lib.rs) and `verify_staged_publication` | The fixture writes a signed delta through SlateDB and awaits durability. Missing or damaged bytes return Corrupt. |
| publish | `publish_group_cut`, `validate_publication`, `commit_manifest` | The conditional root write selects the receipt and clears pending atomically. Stale CAS refreshes and fences. A different key conflicts even with identical bytes. |
| reconcile, blocked, retry | `refresh`, `ensure_healthy`, retained publication lookup | Successful reread resolves an applied write. Failed reread returns OutcomeUnknown and poisons the handle. Exact retry after takeover returns the original receipt without a revision change. |

[project.py](project.py) projects five directed and four seeded Quint ITF runs to
[pending.traces](pending.traces). Columns are operation, reply, revision,
owner, pending generation, staged bytes (0 absent, 1 matching, 2 corrupt),
publisher, published staging generation, effect count, input upper,
head ID and parent ID. A lost response and the
following internal reread form one public call. `lose` drops a successful
PUT response and `blind` also fails the next root read. Seeds 557–560 vary
takeover before or after staging and response loss on both CAS operations.
The [runner](check.sh) regenerates all traces in a temporary directory.
Inspect its diff and the first divergent step before changing any fixture.

The [Rust replay](../../crates/rock-runtime/src/tests/pending.rs) calls
production metadata methods with a real SlateDB over an in-memory object
store and the existing response-loss adapter. It compares replies, returned
reservation keys, staged bytes and independently reread root revisions,
fences, input uppers, full publication histories and all retained values. Pending is private, so the test
observes its identity through reuse and conflicts. It constructs an empty signed delta for each cut
and performs the write directly. It does not exercise SQL computation or the
runtime's staging loop. The extra wrong-key write injects an unreferenced
copy outside the modeled protected key.

Assume atomic versioned conditional writes, authoritative rereads, durable
immutable staged content, distinct identities and correct descriptor
validation. The model considers applied writes with lost replies and a
takeover conflict. It abstracts away unapplied ambiguous writes, retry
budgets, concurrent updates during reread, unrelated metadata, quarantine, GC,
process internals and integer exhaustion. No progress or Rust refinement
proof follows. Keep the [process recovery tests](../../crates/rock-runtime/src/tests.rs)
and [provider qualification](../../docs/planning/qualification.md#5-persistence-and-failure-matrix).

## INV-01 join contribution

[join.qnt](join.qnt) chooses four arbitrary integers in the initial
predicate. Checking state zero is sufficient for this universally quantified
identity. For one matching row pair with old weights a, b and changes da, db,
the batch difference equals both `da*b + a*db + da*db` and the engine's
`da*b + (a+da)*db`. Summing contributions requires a fixed predicate and
finite support. The insert/retract control fails if the cross term is omitted.

[visit_changed_pairs and pair_term](../../crates/rock-engine/src/join.rs)
own enumeration and arithmetic. The [SQL-bound histories](../../crates/g1-verify/tests/join_sql_histories.rs)
exercise these paths with independent bag expectations. Enumeration, NULL
matching, binding, finite-width overflow and error atomicity remain separate
obligations. Both checks trust the specification, Quint translation,
Apalache and its solver.

## MS-201/B0 retained-state feasibility

[branch.qnt](branch.qnt) models one parent at retained cut 1, one child, one
child delta, one pin and seven opaque dependency identities: five inherited
dependencies, one local dependency and one token for a compacted replacement
set. Root revisions and expected revisions are mathematical integers; branch
states and dependency sets are finite. The fork selects the child cut and its
complete inherited closure in one root transition. `childRefs` ranges over the
finite powerset of the dependency domain; the negative closure control omits
exactly one member of the original inherited set. Divergence uses a fresh root
revision and adds one local dependency. Drop removes only child references.
Parent expiry, pin release, retirement, compaction and physical collection
are separate transitions.

The safety assertion requires complete parent and child references (either the
original set or the compacted-set token), an exact child base cut, one effect
per fork/divergence/collection/compaction identity, and no retired or deleted
dependency reachable from a parent, child or pin. One compaction candidate
replaces the parent's original dependency-set reference with the abstract
compacted-set token through a root revision check; child and pin references to
the original set remain unchanged. A candidate must have an explicit
observation marker before it can be installed. A stale candidate must be
rejected after the root advances or the parent expires, and an already retired
or deleted replacement token is rejected. The token represents a complete set
only; it does not choose a physical layout, object encoding or runtime
compaction implementation. The inductive assertion adds finite domains for
sets and state labels. It covers the selected transitions at arbitrary
mathematical-integer revisions in this one-parent/one-child domain. It assumes
atomic versioned root writes, stable dependency identities, an exact retained
cut and immutable base contents. It does not establish a refinement to runtime
code.

Positive Quint traces cover fork and divergence, lost fork and divergence
responses resolved by root readback, exact idempotent retries, a divergence
response lost before CAS followed by unchanged-root readback and exact retry,
with a no-effect assertion on the readback itself, and an unreadable
divergence readback that remains unknown and blocks retry. A false-success
control for an unreadable response also reaches a safety counterexample.
They also cover stale fork and divergence retries, drop while retaining the
parent, fork versus retirement, pin-only retention after parent expiry,
successful compaction from an observed candidate, rejection when no candidate
was observed, rejection of a retired replacement token, stale compaction-
candidate rejection, child and pin reference preservation across compaction,
pin-only retention after the parent expires post-compaction,
retirement versus a stale fork, a stale collection candidate and refresh, and
eventual cleanup after references are released.
The [runner](check.sh)
requires generated ambiguity traces and an ITF for each negative control.
Each negative control must reach `not(safe)`:

| Control | Removed protection | Counterexample state |
| --- | --- | --- |
| `missingClosureTest` | Install the child without one inherited dependency | Active child is missing exactly dependency 3. |
| `staleCasTest`, `divergenceCasTest` | Skip the root revision check | Fork or divergence is selected at the wrong revision. |
| `unretainedBaseTest`, `resurrectionTest` | Allow a fork after its base is unretained or retired | Child makes an unprotected base reachable. |
| `retireReachableTest`, `pinOnlyRetireTest`, `compactionPinOnlyRetireTest` | Retire a dependency while a parent reference remains, or while a pin alone protects it after parent expiry (including after compaction) | A reachable dependency enters retirement. |
| `collectUnretiredTest`, `collectCasTest` | Collect without retirement or with a stale candidate | An unretired object is deleted or collection uses an obsolete root revision. |
| `staleCompactionCasTest` | Install a compacted replacement from a candidate captured before parent expiry while skipping the root revision check | A stale candidate restores a parent reference after the parent was released. |
| `compactionRetiredTargetTest` | Install a compacted replacement whose token was retired while skipping the target availability guard | The parent reaches an already retired dependency. |
| `compactionOutcomeGuardTest` | Lose the committed outcome while preserving its effect count | The state has outcome 0 and one compaction effect. |
| `compactionMissingObservationTest` | Install with base-source/revision fields but no observation marker, skipping its guard | A compaction is selected without a recorded candidate observation. |
| `badDropTest` | Drop the child and clear parent references together | The parent loses its retained base. |
| `duplicateForkTest`, `duplicateDivergenceTest` | Apply a retry as a second effect | The operation effect count exceeds one. |
| `divergenceRetiredLocalTest` | Reuse a retired local dependency | The diverged child reaches a retired identity. |
| `falseAckDivergenceTest` | Acknowledge success after an unreadable divergence readback | An unresolved outcome is reported as success. |

Retirement checks the full current reference set in its root transition.
Collection requires the retirement marker and the candidate's current root
revision. A separate collection-time reachability check is implied by those
invariants in this model, so it is not counted as an independent guard.

### W15 row-image and probe trace

At cut 1 use the W15 optional state-sufficiency pair on the frozen W1-G
relations. Both histories start with customer 1 in North, customer 2 in South
and order 103 for customer 2 worth 700 cents. In history A, customer 1 owns
order 101 for 1000 cents and order 102 for 2000 cents. History B swaps the
amounts on orders 101 and 102. Both histories return North `(2, 3000)` and
South `(1, 700)`; each customer's order count and sum also match.

The next transaction moves customer 1 from North to South and deletes order
101 by its primary key. The deleted preimage is 1000 cents in A and 2000 cents
in B, leaving order 102 at 2000 cents in A and 1000 cents in B. W15 expects:

| Result after the update | History A | History B |
| --- | ---: | ---: |
| North | absent | absent |
| South | `(2, 2700)` | `(2, 1700)` |

These are the expected outputs in the existing W15 independent-oracle case.
The Quint branch model does not execute the oracle or runtime update. The
coordinated [PR #634](https://github.com/trickle-labs/rockstream2/pull/634)
merged the cold W1-G first-update regression for this W15 pair at `eac5d2a`.
The B0 model change [PR #635](https://github.com/trickle-labs/rockstream2/pull/635)
uses that commit as its base, so the runtime regression is present at the model
change's base. Its focused runtime test passed on `38f820c`; it opens the
runtime over an in-memory object store, replays two source transactions within
the existing four-segment limit, and checks the first update against the
existing oracle. It exercises the current full-replay recovery path, not this
abstract branch model or a runtime refinement of it.

The smallest **logical** dependency set for the update is the retained cut and
its plan/schema identity; customer 1's preimage and old region; order
preimages keyed by order ID, including 101 and 102; a customer-keyed order
lookup for customer 1; and the regional count/sum rows for North and South.
The required logical probes are customer 1 by primary key, customer 1's orders
by customer key, order 101 by primary key, then the North and South aggregate
rows. The update retracts both old North order contributions, removes order
101, and adds surviving order 102 under South. A regional total alone cannot
distinguish these histories. The five inherited model IDs stand for an opaque
complete closure; the local and compacted-set token are separate identities.
They do not select physical files, partitions or a storage base.

### Current selected-layout cold path

ADR 0004 selects pure SlateDB arrangement history for the bounded G2 layout.
In the current runtime, `open_views` validates the plans and creates fresh
`JoinCountEngine` instances. `DurableAdmission::open_with_replay_and_groups`
returns the accepted inputs, and `open_fenced_db` opens each group's SlateDB.
After runtime construction, `recover_group` starts from the genesis cut and
applies accepted inputs in source-position order. It verifies each published
SlateDB result record against the rebuilt engine output; the records do not
deserialize primary-key images or operator arrangements. The path is
implemented in [`open_views` and `recover_group`](../../crates/rock-runtime/src/lib.rs),
[`apply_input`](../../crates/rock-runtime/src/lib.rs), the
[`JoinCountEngine`](../../crates/rock-engine/src/join_count.rs) and its
[`join.rs` arrangement probes](../../crates/rock-engine/src/join.rs).

For this W15 case, source-position identity selects the admitted retained cut
and ordered input replay; it does not determine which row images or join
probes make the update correct. The first update after recovery runs against
in-memory arrangements reconstructed by replay. The logical probes above do
not show that durable key-addressable branch state exists or that these probes
are observed on a cold runtime path. The current segment window is four 64 KiB
segments, has no reclamation/checkpoint path, and fails closed at the cap. The
existing [cold W1-G continuation](../../crates/rock-runtime/tests/w1g/continuations.rs)
is a full-replay control. The [#634 W15 first-update regression](https://github.com/trickle-labs/rockstream2/pull/634)
now supplies the coordinated cold runtime/oracle trace. The B0 model change
[PR #635](https://github.com/trickle-labs/rockstream2/pull/635) merged at
`889edba` after independent review; its exact head `40d047c` passed Formal CI.
Formal verification also passed on integrated main `9f0c8e1` in
[run 287](https://github.com/trickle-labs/rockstream2/actions/runs/49888940673).
B0 remains incomplete: these results establish no runtime branch, physical
base, runtime refinement, zero-replay or zero-copy guarantee, or broader
recovery bound.

### MS-148 immutable subscription grants

The `immutableGrant` module in [delivery.qnt](delivery.qnt) checks one slot with
a two-tick grant lifetime, at most three writer epochs, six cuts, one independent
pin and one end receipt. The serialized writer samples its suspension-aware
clock before preparing the existing registration control. Selection can complete
after the deadline, and usability still compares against the original sample.
Recovery changes the epoch and preserves both the durable position and the
existing end receipt while starting without local access. The cold poll action
abstracts #819's serviceable Ack opportunity at the lag-three boundary.

Directed checks cover exact expiry, delayed selection, completion after expiry,
two replacement clock values, same-cut reacquisition, cold Ack priority and
sticky clock loss. Negative controls extend a deadline, carry an old grant into
a new epoch and discard both a protected position and its receipt before a
required poll. The G2 lane runs 1,000 sampled traces of up to 20 steps (seed 557)
in addition to the directed runs. The existing renewable delivery model remains
the legacy-profile regression. These checks abstract fencing, cryptographic
receipt validation, admission and the duration of a serviceable poll. The native
tests and [live fixture](../../scripts/native_ms148_ack.py) cover those boundaries.
