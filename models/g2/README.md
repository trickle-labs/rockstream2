# G2 publication and join checks

The [formal workflow](../../.github/workflows/formal.yml) runs the proof
and fixture checks on every PR, push to main and manual dispatch. It runs
in parallel with Fast, which exercises the Rust replay. The workflow uses a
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

Quint 0.34.0 downloads Apalache 0.62.4 on first local use. Use a clean
local endpoint (port 8822) and check the reported backend version.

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
child delta, one pin and six opaque dependency identities (five inherited,
one local). Root revisions and expected revisions are mathematical integers;
branch states and dependency sets are finite. The fork selects the child cut
and its complete inherited closure in one root transition. A lost response is
resolved by rereading that root; exact retry is idempotent. Divergence uses a
fresh root revision and adds one local dependency. Drop removes only child
references. Parent expiry, pin release, retirement and physical collection
are separate transitions.

The safety assertion requires complete parent and child references, an exact
child base cut, one effect per fork/divergence/collection identity, and no
retired or deleted dependency reachable from a parent, child or pin. The
inductive assertion adds finite domains for sets and state labels. It covers
the selected transitions at arbitrary mathematical-integer revisions in this
one-parent/one-child domain. It assumes atomic versioned root writes, stable
dependency identities, an exact retained cut and immutable base contents.
It does not model a storage layout or establish a refinement to runtime code.

Positive Quint traces cover fork and divergence, lost fork and divergence
responses resolved by root readback, exact idempotent retries, stale fork and
divergence retries, drop while retaining the parent, fork versus retirement,
retirement versus a stale fork, a stale collection candidate and refresh, and
eventual cleanup after references are released. The [runner](check.sh)
requires a generated ambiguity trace and an ITF for each negative control.
Each negative control must reach `not(safe)`:

| Control | Removed protection | Counterexample state |
| --- | --- | --- |
| `missingClosureTest` | Install the child without its inherited closure | Active child has an incomplete base. |
| `staleCasTest`, `divergenceCasTest` | Skip the root revision check | Fork or divergence is selected at the wrong revision. |
| `unretainedBaseTest`, `resurrectionTest` | Allow a fork after its base is unretained or retired | Child makes an unprotected base reachable. |
| `retireReachableTest` | Retire a dependency while a parent reference or pin remains | A reachable dependency enters retirement. |
| `collectUnretiredTest`, `collectCasTest` | Collect without retirement or with a stale candidate | An unretired object is deleted or collection uses an obsolete root revision. |
| `badDropTest` | Drop the child and clear parent references together | The parent loses its retained base. |
| `duplicateForkTest`, `duplicateDivergenceTest` | Apply a retry as a second effect | The operation effect count exceeds one. |
| `divergenceRetiredLocalTest` | Reuse a retired local dependency | The diverged child reaches a retired identity. |

Retirement checks the full current reference set in its root transition.
Collection requires the retirement marker and the candidate's current root
revision. A separate collection-time reachability check is implied by those
invariants in this model, so it is not counted as an independent guard.

### W15 row-image and probe trace

At cut 1 use the W15 optional state-sufficiency pair on the frozen W1-G
relations. Both histories start with customer 1 in North, customer 2 in South
and order 103 for customer 2 worth 700 cents. History A has order 101 for
customer 1 at 1000 cents and order 102 at 2000 cents; history B swaps those
two order amounts. Both batch evaluations return North `(2, 3000)` and South
`(1, 700)`. They also agree on customer 1's order count and sum.

The next transaction changes customer 1 from North to West and deletes order
101 by its primary key. The deleted preimage is 1000 cents in A and 2000 cents
in B, so the surviving order 102 contributes different amounts:

| Result after the update | History A | History B |
| --- | ---: | ---: |
| North | absent | absent |
| South | `(1, 700)` | `(1, 700)` |
| West | `(1, 2000)` | `(1, 1000)` |

I called the existing independent [`w1g-oracle::evaluate`](../../crates/w1g-oracle/src/lib.rs)
batch function with these two cut-1 snapshots, then with each updated
snapshot; it produced the rows above. The comparison is an oracle check for
this single W1-G update, not a proof of branch isolation or an
incremental-runtime result.

The smallest **logical** base needed for these probes is the retained cut and
its plan/schema identity; customer 1's keyed row image and old region; the
order primary-key images for 101 and 102; a customer-keyed order lookup for
customer 1; and the regional count/sum accumulators for North, South and the
new West group. The update probes customer 1 by ID, its orders by customer ID,
and order 101 by primary key. It retracts both old North order contributions,
deletes order 101, and adds the surviving order 102 to West. A regional total
alone cannot answer that update. The six model dependency IDs stand for an
opaque complete closure; they are not a selected physical partitioning of
these structures.

This W15 trace consumes an already selected logical cut. It does not depend on
MS-100's source-position identity encoding; source admission must still select
the exact cut before these row probes. The current four 64 KiB source-segment
limit remains fail-closed and has no reclamation or checkpoint path. The
existing [cold W1-G continuation](../../crates/rock-runtime/tests/w1g/continuations.rs)
remains a full-replay control; this B0 work does not establish zero replay,
zero copy, a runtime branch, a physical layout or broader recovery bounds.
