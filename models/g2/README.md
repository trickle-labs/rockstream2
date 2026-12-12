# G2 publication and join checks

Run `models/g2/check.sh` from the repository root after `cargo fetch --locked`.
Use the repository Rust toolchain, Python 3, Node, Quint 0.34.0
(`npm install -g @informalsystems/quint@0.34.0`) and Java 21. As for
[G0.3](../g0/README.md), Quint downloads Apalache 0.62.4 on first use.
Use a clean local endpoint (port 8822) and check the reported backend version.
The focused command checks induction, the algebraic identity, the control
examples, fixture drift and both Rust suites. Ordinary Cargo tests replay
the checked-in examples without installing a solver.

## M2 publication

[ADR 0004](../../docs/adr/0004-arrangement-storage.md) selects a durable
reservation before staging. The [G0.3 probe](../g0/protocol.qnt) retains
its historical namespace, receipt and GC cases. Use [pending.qnt](pending.qnt)
for this slice of the selected protocol.

The model tracks one active default group at its first publication (upper
zero, no parent), one pending slot, one retained outcome, one cached writer
and the current authority. Scope, input, plan, schema and membership are fixed.
For fixed content the staging generation identifies the immutable key and
the publishing generation identifies the operation. Generation zero denotes
absence. Revision and generation use mathematical integers. Only reservation,
takeover and publication advance the revision. A takeover preserves the
reservation and can leave an old handle with its previous CAS version.

The inductive assertion strengthens `safety` with state domains, the relation
between the writer's base revision and authority, the original reservation,
the committed effect count and the meaning of an outstanding lost response.
Apalache checks initiation, one arbitrary step from that assertion and
implication of safety. This covers arbitrary execution lengths in the stated
domain. The negative runs deliberately bypass the CAS, skip byte verification,
replace the pending or published key, count a second effect or mishandle
a failed reread (false success or continued use). Each must reach a safety violation.

| Model action | [Metadata implementation](../../crates/rock-meta/src/durable.rs) | Observable result |
| --- | --- | --- |
| reserve, recover | `reserve_group_publication`, `same_publication_content` | First successful root CAS protects a key without advancing visibility. A match reuses it. A different descriptor conflicts. |
| reopen | `open_with_replay`, `advance_fence` | A higher generation takes over. The staging key retains its original generation. |
| stage | [runtime staging](../../crates/rock-runtime/src/lib.rs) and `verify_staged_publication` | The fixture writes a signed delta through SlateDB and awaits durability. Missing or damaged bytes return Corrupt. |
| publish | `publish_group_cut`, `validate_publication`, `commit_manifest` | The conditional root write selects the receipt and clears pending atomically. Stale CAS refreshes and fences. A different key conflicts even with identical bytes. |
| reconcile, blocked, retry | `refresh`, `ensure_healthy`, retained publication lookup | Successful reread resolves an applied write. Failed reread returns OutcomeUnknown and poisons the handle. Exact retry after takeover returns the original receipt without a revision change. |

[project.py](project.py) projects four directed Quint ITF runs to
[pending.traces](pending.traces). Columns are operation, reply, revision,
owner, pending generation, staged bytes (0 absent, 1 matching, 2 corrupt),
publisher and published staging generation. A lost response and the
following internal reread form one public call. `lose` drops a successful
PUT response and `blind` also fails the next root read. To inspect changes,
run `quint test pending.qnt --backend typescript --out-itf '/path/to/empty-dir/{test}.json'`
from this directory and `python3 project.py /path/to/empty-dir`. Review
the first divergence before replacing any expectation.

The [Rust replay](../../crates/rock-runtime/src/tests/pending.rs) calls
production metadata methods with a real SlateDB over an in-memory object
store and the existing response-loss adapter. It compares replies, returned
reservation keys, staged bytes and independently reread root revisions,
fences and full publication histories. Pending is private, so the test
observes its identity through reuse and conflicts. It constructs the delta
and performs the write directly. It does not exercise SQL computation or the
runtime's staging loop. The extra wrong-key write injects an unreferenced
copy outside the modeled protected key.

Assume atomic versioned conditional writes, authoritative rereads, durable
immutable staged content, distinct identities and correct descriptor
validation. The model considers applied writes with lost replies and a
takeover conflict. It abstracts away unapplied ambiguous writes, retry
budgets, concurrent updates during reread, unrelated metadata, multi-cut chains, quarantine, GC,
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
