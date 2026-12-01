# Semantics, incremental algebra, and compilation

**Status:** proposed design; no Rockstream 2 engine or SQL capability is implemented by this documentation PR. **Date:** 2026-11-26. Read [DESIGN.md](../../DESIGN.md) first and [SQL and API contracts](../reference/sql-and-apis.md) for the proposed public surface. The G0–G6 labels refer to the [implementation gates](../planning/implementation-plan.md), not release promises. G5 is an advanced capability track: each feature must qualify independently and need not block G6 production qualification of a smaller surface.

## Capability adoption

[ADR 0013](../adr/0013-minimum-mechanisms-and-independent-qualification.md) preserves workload-wide IVM as the product goal while splitting its mechanisms: `G3b-S` qualifies canonical sharing inside one publication group with one cadence; `G3b-F` qualifies bounded eligible factorization; `G3b-I` qualifies independent schedules, arbitrary-cut history and online isolation; `G3b-P` qualifies evidence-triggered pipelining. A release selects only the capabilities needed for its declared workloads and qualifies their combination. The first-order baseline and exact semantic obligations remain mandatory.

## 1. The semantic contract

Rockstream 2 is a SQL-first streaming database. Its internal unit of optimization is the whole admitted workload: compatible views can reuse subexpressions, arrangements and maintenance work while retaining their own freshness, retention and publication contracts. This internal computation model does not expand the initial public product into arbitrary user-defined distributed programs.

The semantic model is a sequence of finite weighted relations. For a relation with row type `T`, `ZSet<T>` is a finite-support function `T → Z`. Addition sums multiplicities; negation retracts them. SQL input and output snapshots are bags with nonnegative multiplicities. Signed intermediate deltas are legal; a negative committed table multiplicity is an error, not a negative number of database rows.

Within a consistency domain, `Epoch` is a totally ordered logical number. If `ΔR_e` is the complete input change at epoch `e`, then:

```text
R_e       = R_(e-1) + ΔR_e
O_e       = Q(R_e)
ΔO_e      = Q(R_e) - Q(R_(e-1))
O_e       = O_initial + Σ_(i ≤ e) ΔO_i
O_initial = Q(R_initial)
```

For a newly empty database, `R_initial` is empty. `Q(empty)` is not always empty: an ungrouped `COUNT(*)` produces one row containing zero. Initialization is part of the circuit and must be published exactly once. Backfill instead establishes `Q` at a pinned nonempty input cut `C`, followed by changes with epochs `e >= C`.

The required invariant is equality of complete typed bags between incremental evaluation and batch evaluation at every published cut. At the G1 in-memory update boundary, successful completion of an epoch may return a consolidated result delta rather than materializing the entire result; the full result remains independently checkable at every required cut, including initialization and empty changes. This is not a durability acknowledgement or a change to the publication contract. Ordered output additionally obeys its ordering contract. For an opted-in approximate numeric capability, equality is replaced by that capability's stated error and reproducibility contract; this never weakens exact capabilities.

DBSP provides a compositional framework for expressing integration, differentiation, and incremental transformations. Rockstream adopts that mathematical foundation; this is separate from choosing Feldera's DBSP runtime as an implementation dependency. The preferred native executor, any reused runtime components, the reference interpreter, lowering rules, and persistence protocol all require their own evidence. The paper is neither proof of this compiler nor a general performance guarantee. [S1]

A logical cut `C` includes exactly epochs `e < C`; the equations above use an after-epoch snapshot, so `R_e` corresponds to cut `e + 1`. A published exclusive upper `Cp = 28` includes epoch 27. The computed upper `Cc` certifies completed evaluation; the published upper `Cp <= Cc` additionally certifies protected durable state and an authoritative publication. An operator's computation frontier is not a durability acknowledgement. Domain-local epochs from different domains cannot be compared. A `SourceCut` describes the complete native source positions and imported relation versions represented by a snapshot; it is not a global clock.

An input transaction supplies an atomic set of changes. Intermediate retractions, transient negative counts, and intermediate join results are invisible until the whole epoch has been evaluated and published. In G1, atomic rejection applies to the composed in-memory plan, not just an individual operator: a late typed arithmetic or resource error leaves its input/arrangement and operator state, visible result and completed cut unchanged. Prefer affected-key preparation and a commit with no recoverable error path or bounded rollback at the plan boundary; pending outputs must not escape, temporary reservations must be released and any retained backing must remain charged. No per-operator transaction framework is required. This is the pure-kernel contract, not permission to discard durably accepted G2 input or bypass view/group quarantine. Direct-write validation rejects invalid transactions before durable acceptance. By default from G2 onward, each independent materialized view owns its own lightweight result publication head consuming the ingestion domain, while views requiring joint atomic visibility are placed into an explicit named **atomic publication group** (`WITH (publication_group = '...')`). If a valid, durably accepted input later causes a derived view to hit a runtime arithmetic or resource error (such as `DECIMAL` overflow or division by zero), the engine commits a durable **`Active → Quarantined`** transition for that failing view (or its coupled atomic `publication_group`) at its last valid published cut with an explicit `ERROR` diagnostic—preventing crash-restart loops—while unaffected views continue advancing. While quarantined, `WAIT FOR PUBLICATION` and `read-your-writes` covering `>= failed_epoch` fail fast with `RS_VIEW_QUARANTINED`. A quarantined view's retention pin remains subject to its configured retention budget (`IncrementalRetained → BackfillRequired` on quota expiry) so it cannot indefinitely block compaction for healthy siblings; repair alters or replaces the failing view and replays incrementally while retained history exists, or backfills cleanly from a base snapshot plus tail once history expires (explicit recreate/rebuild in G2; online backfill in G3a `P3.2a`)—never silently skipping accepted input.

### Logical MVCC and bounded batching

**Stage:** Profiles without `G3b-I` retain latest, pinned and a bounded recent set of published versions and promise published interval-boundary cuts. Full arbitrary-cut coverage `[S_hot, Cp]` is introduced at `G3b-I` ([ADR 0013](../adr/0013-minimum-mechanisms-and-independent-qualification.md)).

Maintained relations and shared arrangements expose retained logical cuts independently of physical checkpoints. Let `S` be the inclusive earliest supported cut and `S_hot` the earliest fine-grained cut (`S <= S_hot <= Cp`):
- In the **hot fine-grained window `[S_hot, Cp]` at G3b-I**, exact immutable delta segments support every logical cut `C` (including intermediate nonlinear results for `DISTINCT`, `MIN`/`MAX`, and outer joins):

```text
R@C = R@S_hot + Σ_(S_hot <= e < C) ΔR_e, for S_hot <= C <= Cp
```

- In **longer retention `[S, S_hot)`**, periodic consolidated checkpoint bases (or explicitly budgeted archived deltas) bound state growth so hot keys do not accumulate unbounded uncoalesced per-epoch versions inside an LSM tree.

Empty changes still carry progress and lineage. A published descriptor declares exact coverage; descriptors without `G3b-I` declare supported interval-boundary cuts, while `G3b-I` may advertise arbitrary cuts in its qualified hot window. Missing or expired cuts always return explicit errors rather than falling back to newer data. Consolidating across epochs is legal only below `S_hot` when no active pin or promised intermediate cut requires them.

## 2. SQL meaning belongs to Rockstream

DataFusion and Arrow are valuable parsing (`sqlparser`), binding, and compatible expression components, but they do not define the product's SQL contract. DataFusion exposes configurable dialect and null ordering, can ignore `VARCHAR(n)` length constraints, caps standard `Decimal128` at precision 38 (insufficient for widened checked Z-set accumulators over `DECIMAL(38, s)` or large transient batches), and evaluates vectorized arrays where masked `CASE`/`AND` branches require explicit division-by-zero/overflow guards. Consequently, Rockstream owns its semantic binder adapter, checked widened integer/decimal accumulator kernels, and guarded scalar error semantics rather than assuming DataFusion matches PostgreSQL. [S2]

At P1.1 preserve logical type/extension identity and relevant versioned metadata independently of the physical Arrow type; two equal storage types need not mean the same SQL type. Unknown or unsupported logical types fail explicitly. Do not add UUID, JSON or other later-gate SQL support merely because DataFusion 56 preserves extension metadata. At P1.4 use the pinned compatible Arrow 60/DataFusion 56 adapter and selected expression kernels only where the exact result, NULL, cast, collation, overflow, masked-error and volatility contract is independently verified against the PostgreSQL 18.7 baseline or a declared independent expectation. Keep the pure IR/reference interpreter independent; prefer upstream implementations of compatible kernels to duplicating them. Resolve the smallest compatible upstream crate/feature set that meets the actual admitted behavior. Use explicit schema inputs for binding; do not introduce a second SQL execution runtime, catalog/provider service or optimizer pipeline merely to bind G1 SQL. Check admission before normalization can erase unsupported constructs, using upstream parsing/binding representations where sufficient. The engine may call qualified pure upstream scalar kernels directly, but never through `rock-sql` or by carrying DataFusion plans/physical expressions through the pure IR. Use direct checked Rust for small semantic adaptations where upstream behavior differs; a generic expression/plugin interface is not required.

Each durable catalog object (G2) records a `SemanticVersion` and semantic identity; use structural descriptors in G1, not a fingerprint service. A later digest is an accelerator, never a substitute for full descriptor equality. Binding resolves names to stable `RelationId` and `FieldId` values; renaming a column does not change its identity. Expression nodes preserve result type, nullability, collation, overflow mode, volatility, and error behavior, deriving these facts from validated types and operators rather than duplicating them in metadata where possible. Kernel upgrades must preserve these properties or introduce a new semantic version and an explicit migration.

| Area | Required contract and implementation consequence |
| --- | --- |
| NULL | Predicates use SQL three-valued logic; `WHERE` retains only TRUE. Ordinary equality joins do not match NULL keys. Grouping and `DISTINCT` use their separate SQL equivalence relation, in which NULL values group together. |
| Duplicates | Projection combines identical result rows by adding weights. Join multiplicities multiply. `UNION ALL` adds bags; `UNION` includes thresholding. No implicit deduplication of user data. |
| Aggregates | `COUNT(*)` counts all rows; `COUNT(x)` counts non-NULL values. `SUM`/`AVG` maintain a non-NULL count as well as numeric state. Group disappearance and an empty ungrouped aggregate are distinct cases. |
| Exact numbers | G2 supports signed integer types and declared decimal precision up to 38. Every arithmetic operation has checked range and specified scale/rounding rules. Aggregation uses wider checked intermediates or a bounded exact representation; no wraparound or hidden conversion to float. Higher precision is rejected until separately qualified. |
| Float | Scalar and aggregate behavior must specify NaN, infinities, signed zero, comparison, and serialization. FLOAT aggregation is a separate opt-in experimental capability until its reproducibility/error model qualifies. Float reassociation is not an exact algebraic rewrite. |
| Text | The initial comparison/equality contract is versioned binary UTF-8 collation. Locale-sensitive collation requires a pinned implementation/version and separate qualification; it cannot share binary-collated arrangements. |
| Time | `TIMESTAMPTZ` stores an instant at declared precision. Timezone-dependent operations bind a timezone and timezone-database version. Event time, processing time, and logical epoch are distinct fields. |
| Ordering | A relation is unordered unless an ordered operator or final query requests order. NULL placement is explicit in physical keys. Persisted Top-K has a deterministic tie policy recorded in its plan. |
| Errors | Division by zero, invalid cast, overflow, unsupported expression, and invalid multiplicity are typed errors. The optimizer cannot rewrite away an observable error unless equivalence under the documented evaluation rules is established. |
| Volatility | Maintained expressions must be deterministic from their explicit inputs. Randomness, external network calls, wall-clock reads, and session-dependent functions are rejected unless converted into durable input data. |

PostgreSQL documents the empty-input and NULL behavior that the chosen aggregate subset should match; type-return differences must be listed as deliberate compatibility exceptions and tested. [S3] The oracle runs against a pinned supported PostgreSQL image with fixed timezone, collation, settings, and explicit casts. It does not assume every DataFusion output type equals PostgreSQL's. A small independent bag interpreter is also necessary: comparing two paths that use the same buggy expression kernel is not independent validation.

## 3. Primitive rules and difficult operators

### Linear operators and joins

Deterministic map, filter, projection, and flat-map distribute over weighted addition. A flat-map must emit exactly the same values when retracting a row as when inserting it. Its fanout is subject to a resource budget.

The P1.2 inner equi-join contract requires at least one pair of input fields with identical logical types, including collation. Each pair compares its own left and right field; a NULL in any key component prevents a match. Output concatenates the left and right fields in order, retaining their types and nullability. Output FieldIds must be unique; source aliases can project to fresh output identities before a self-join. Repeated references to the same RelationId must use the same source schema. The independent snapshot interpreter multiplies nonnegative input weights with checked output conversion and rejects an unrepresentable bag. It validates both sources even if one is empty. This is an internal semantic contract; the incremental join and SQL path remain separately owned by P1.3/P1.4.

Join construction rejects excessive plan depth, node count, key storage and schema storage before building the output. Reference evaluation requires caller-supplied cumulative work, row and logical-byte limits, including intermediate results and Cartesian comparisons; exhaustion returns a controlled error. The caller owns the input plan and source backing; consuming a rejected caller-owned plan still requires destroying that input. Logical accounting does not qualify physical allocator behavior, which remains P2.5 work. Plan constructors also bound plan and expression depth; expression validation bounds node visits and rejected caller-owned expression trees are dropped iteratively without allocating auxiliary storage.

The initial incremental join admits two distinct direct sources and applies both batches as one complete epoch. It indexes full rows by join key, retains NULL-key rows for input validation without matching them, prepares all deltas and output before changing either arrangement, and bounds logical state, input, output, work and peak preparation. Other plan shapes and self-joins remain unsupported on this path. Fallible preparation and conservative logical accounting do not qualify physical allocator behavior.

For a bilinear inner join, with `L0` and `R0` the pre-epoch snapshots:

```text
L1 = L0 + ΔL; R1 = R0 + ΔR
Δ(L ⋈ R) = (ΔL ⋈ R0) + (L0 ⋈ ΔR) + (ΔL ⋈ ΔR)
          = (ΔL ⋈ R0) + (L1 ⋈ ΔR)
```

The runtime chooses one decomposition and records whether each arrangement access uses pre-change or post-change state. It must not combine the three-term formula with a post-change `R1` in the first term. For one matching key, `L0 = 2`, `R0 = 3`, `ΔL = +1`, and `ΔR = -1`: the delta is `3 - 2 - 1 = 0`, and both old and new join multiplicities are six. This belongs in every implementation's exact regression suite.

The existing Rockstream differentiation pass already lowers relational nodes into physical operators. The new design makes the state-version obligations explicit in IR and verification rather than relying on a scheduling convention. The existing IVM document's first join formula uses `R1` alongside a separate cross term; this proposal deliberately uses unambiguous pre/post notation. That observation concerns documentation, not a claim that existing execution is incorrect. [S4]

### Distinct, outer joins, and absence

`DISTINCT` maintains support counts and emits only transitions across zero at a complete logical epoch. Outer joins maintain match counts for each preserved-side row/key. A left row's NULL-extended output exists exactly when its match count is zero; a first match retracts it, and deletion of the last match restores it. Duplicates, NULL keys, and simultaneous changes on both sides must be covered. FULL OUTER JOIN requires both unmatched sides.

Semi joins retain left multiplicity when right support is positive. Anti joins retain it when support is zero. `NOT IN` is not a synonym for an anti equi-join: NULL on the right can make the result UNKNOWN. Decorrelation therefore carries null-aware existence state rather than applying a blanket rewrite. Nonlinear threshold decisions wait for complete input changes at the relevant epoch.

### Aggregation and ordered state

The internal P1.2 COUNT reference groups by selected input fields, including NULL as a group key. COUNT(*) sums source multiplicities; COUNT(expr) sums only rows where the checked expression is non-NULL. A nonempty all-NULL group remains present with count zero. Ungrouped empty input returns one BIGINT zero row; grouped empty input returns no rows. Count conversion is checked and reference work/row/byte budgets remain cumulative. This does not implement incremental or SQL aggregate execution.

An aggregate implementation defines its state type, identity, update law, merge law, finalize function, NULL handling, empty-input behavior, and retraction strategy. These are semantic obligations, not a required aggregate trait, registration system or separately executed merge path in G1; start with concrete state and functions, retaining the applicable laws. `AVG` uses exact sum plus non-NULL count before a specified final division. `MIN`/`MAX` with deletions retain an ordered multiset or equivalent recoverable index, not merely the current extremum. `COUNT(DISTINCT x)` needs support counts for distinct values. Approximate sketches that cannot retract cannot be advertised as exact delete-capable aggregates.

Exact accumulator capacity must cover legal transient delta consolidation, not only the declared output type. Otherwise a delete/insert reordering could overflow an intermediate state even when the final epoch result is representable. `G0.1` fixes the exact `DECIMAL(18, 2)` / `BIGINT` rules for `W1-G` and its independent oracle, and `P1.1`/`P1.3` (G1) fixes and proves the full G1/G2 widened accumulator and type-return matrix for signed integers and `DECIMAL(p, s)` (`p <= 38`) under the weight/count limits; a bounded arbitrary-precision fallback is preferable to order-dependent numeric results. Final output casts and empty-group transitions occur after complete-epoch consolidation. Resource rejection remains explicit and cannot publish a partial group. Evaluate available checked wide-integer primitives against the complete range proof before implementing custom arithmetic; neither a physical Decimal256 representation nor an upstream aggregate alone proves the transient bound.

#### P1.1 logical decimal descriptor

The internal decimal descriptor records precision in `1..=38` and declared scale in `-1000..=1000`. This proposed contract covers negative scales and scales greater than precision. A value stores an `i128` coefficient with absolute magnitude below `10^precision`, representing the coefficient multiplied by `10^(-scale)`. Construction validates both descriptor and coefficient, including the minimum signed integer. Precision and scale participate in structural identity. SQL numeric equality, coercion, rounding and output types require their own contracts and evidence.

PostgreSQL 18 permits declared scales from -1000 through 1000, including values above the precision. Arrow 60 Decimal128 uses an `i8` scale and rejects positive scales greater than precision, so the logical descriptor is not a statement that every valid value can be represented as an ordinary Arrow Decimal128 field. The actual Arrow conversion must preserve logical identity or fail explicitly, and must be independently tested at its boundary. The owning tests and PostgreSQL scale observations are recorded in [#141](https://github.com/trickle-labs/rockstream2/issues/141).

#### P1.1 direct-input aggregate matrix and bounded derived numeric

The following is the target for a direct, homogeneous aggregate input. It is not a claim that these operators, SQL paths, or the complete G1/G2 numeric matrix are implemented. Signed inputs are `SMALLINT`, `INTEGER`, `BIGINT`, and declared `DECIMAL(p,s)` with `1 <= p <= 38` and `-1000 <= s <= 1000`. Let `M = 2^63 - 1`. The result of `COUNT(*)` or `COUNT(x)` must fit `BIGINT`; overflow is explicit. Total group support and the non-NULL count used internally by `SUM`/`AVG` remain widened under the actual admitted state/row bounds; they are not narrowed to `M` merely because a SQL `COUNT` result has that limit. Complete-epoch validation happens before publication.

| Aggregate | Input | SQL result type | Empty or all-NULL argument |
| --- | --- | --- | --- |
| `COUNT(*)` | any rows | `BIGINT` | zero on empty input |
| `COUNT(x)` | any admitted type | `BIGINT` | zero |
| `SUM(x)` | `SMALLINT`, `INTEGER` | `BIGINT` | `NULL` |
| `SUM(x)` | `BIGINT`, `DECIMAL(p,s)` | derived `NUMERIC` | `NULL` |
| `AVG(x)` | any listed numeric type | derived `NUMERIC` | `NULL` |

These result types and empty-input rules follow the [PostgreSQL 18 aggregate contract](https://www.postgresql.org/docs/18/functions-aggregate.html). Group presence uses widened total row multiplicity, separately from each argument's non-NULL count; do not narrow that support to `BIGINT` unless `COUNT(*)` is actually requested. For example, two distinct all-NULL argument rows with weights `M` and `1` form a present group whose `COUNT(x)` is zero and whose `SUM(x)` and `AVG(x)` are `NULL`. Requesting `COUNT(*)` for that same group overflows its result. A nonempty all-NULL group is present with `COUNT(x) = 0` and `SUM(x) = AVG(x) = NULL`. An ungrouped aggregate produces its one result row even on empty input; a grouped aggregate produces no row for an absent group. SQL expression errors remain observable; an epoch that fails count, overflow or resource checks changes no published state or cut.

For group-support accounting under the current in-memory bound, at most `U <= 2^64 - 1` distinct snapshot rows each have nonnegative `i64` multiplicity, so completed support is at most `U*M < 2^127`. A complete epoch has at most `N <= 2^64 - 1` signed `i64` changes, each of magnitude at most `2^63`; previous support plus any change prefix has magnitude less than `2^128`. A checked `i256` can therefore prepare support without transient order-dependent overflow; validate the final nonnegative support against admitted row/state/work limits before commit. This argument depends on the stated distinct-row and delta bounds, not on `COUNT(*)` being selected. Retain independent large-support, invalid-retraction and retry tests when this path is implemented.

`SUM`/`AVG` first accumulate the exact signed sum and widened non-NULL count over the complete epoch. `SUM(SMALLINT/INTEGER)` checks conversion to `BIGINT` at finalization; a transient contribution ordering cannot cause an otherwise representable final sum to fail. `SUM(BIGINT/DECIMAL)` preserves the exact sum as derived `NUMERIC`. `AVG` divides the exact sum by the positive non-NULL count using PostgreSQL 18's selected decimal display scale and rounding, rather than a fixed number of fractional places. PostgreSQL selects that scale using the normalized base-10000 weights and first digits of sum and count, at least their display scales, clamped to `0..=1000`; ties round away from zero. Its [division and aggregate implementation](https://raw.githubusercontent.com/postgres/postgres/REL_18_7/src/backend/utils/adt/numeric.c) defines the compatible case. PostgreSQL's aggregate state stores its count in `i64`; for larger admitted Rockstream counts, applying that same numeric-division rule to the widened denominator is a Rockstream-defined extension, not a claim of PostgreSQL aggregate parity. For example, PostgreSQL 18.7 returns scale 16 for `AVG(1,2,2)` as numeric, but scale 0 for `AVG(999999999999999999,999999999999999998)` as bigint. `AVG` of `1e-1000, 0, 0` at `DECIMAL(1,1000)` rounds to zero at scale 1000. These examples do not replace executable conformance tests.

Derived `NUMERIC` has PostgreSQL's unconstrained numeric result type, distinct from a declared `DECIMAL(p,s)` input and from its physical representation. For this direct-input aggregate contract it represents a finite signed decimal coefficient and display scale in `0..=1000`; numerical equality and ordering cannot depend on trailing zeroes or a declared input descriptor. Preserve any display scale observable by the SQL boundary. Do not silently cast results back to input precision, or expose this bounded internal result as support for unbounded user-declared `NUMERIC`. Arbitrary user-declared numeric, NaN and infinities remain unsupported. The full type, equality, display, conversion and SQL binding paths require independent tests before use.

For `U <= 2^64 - 1` distinct snapshot rows and `M = 2^63 - 1`, the non-NULL count `C <= U*M < 2^127`. With `D = 10^38 - 1`, a completed exact sum coefficient has magnitude at most `C*D < 10^77`. For at most `N <= 2^64 - 1` signed changes of magnitude at most `W = 2^63`, every preparation prefix has magnitude at most `(C + N*W)*D = 34028236692093846342648111928434910822159717633079061536573518880715650891775 < 2^255`, so checked signed `i256` is sufficient independent of change order. This is a wider target than the current helper's `i64::MAX` previous-count admission below; that helper cannot yet implement the full bound.

To materialize a direct-input decimal aggregate at PostgreSQL display scale `r`, write the input value as coefficient times `10^(-s)`. For a homogeneous declared decimal input, PostgreSQL preserves its nonnegative input display scale through the sum; its division scale is at least that display scale and at most 1000. Thus `0 <= r - s <= 2000`; integer inputs use `s = 0`. A straightforward AVG numerator `abs(sum_coefficient) * 10^(r-s)` is therefore less than `10^2077`. Division by positive count followed by one rounding increment fits a conservative **2078 decimal digits**: at most 6903 magnitude bits, 216 32-bit binary limbs, or 231 base-10^9 limbs. A SUM materialized at display scale `max(s,0)` fits the same bound. This bounds one mathematical magnitude, not the aggregate's total allocation or work: account for every concurrent numerator, quotient, remainder, output, capacity and temporary, and reject resource exhaustion before growth. A widened denominator can require up to 127 bits; a division algorithm must also bound its remainder and scratch arithmetic. The output can require more than 256 bits even for declared precision one: PostgreSQL 18.7 returns a 1000-digit integer for the average of `1e1000, 0, 0` at `DECIMAL(1,-1000)`.

The current [weighted-sum tests](../../crates/rock-core/tests/numeric.rs) cover preparation only under the narrower helper bound, and the [W1-G fixture](../../fixtures/w1g/README.md) covers a much narrower decimal sum. Neither implements or verifies this aggregate result matrix or widened previous-count preparation. Add independent weighted histories with non-NULL support above `M`, including exact cancellation, representable SUM/AVG and retry, and a case where selecting `COUNT(x)` over the same input correctly overflows. Arrow 60's checked `i256` is sufficient for the preparation bound, not every derived value. A wider implementation must compare bounded upstream reuse and actual temporary allocation behavior with a simpler fixed-storage approach; an infallible arbitrary-precision API is not by itself a resource proof. Mixed-scale arithmetic, derived inputs, nested expressions, their precision/scale growth and the full G1/G2 type-return matrix remain open and require separate bounds and conformance evidence. Resource errors do not authorize narrowing the declared input scale range.

#### P1.1 weighted coefficient preparation

The initial internal `rock-core::numeric::checked_weighted_sum` accepts a previously committed exact sum and non-NULL count, then prepares a sum from a bounded slice of signed weights and same-scale coefficients. Coefficients must have magnitude at most `D = 10^38 - 1`; signed integer values also fit this bound. The caller validates each value against its actual logical precision and scale, counts the whole slice against its work budget, maintains group and non-NULL counts, checks the completed sum against its result type, and commits only after the complete plan succeeds. A work-limit, invalid-coefficient, invalid-previous-state or checked-arithmetic error returns no prepared sum. This helper does not define an aggregate result type, SQL rounding, NULL behavior, or composed-plan atomicity.

For a previous count `C <= 2^63 - 1`, the checked previous sum is bounded by `C * D`. Each change contributes at most `W * D`, where the absolute value of any signed i64 weight is at most `W = 2^63`. On supported targets a slice has fewer than `2^64` entries. For `N <= 2^64 - 1` entries, the magnitude of every prefix is at most `(C + N*W)*D = 17014118346046923173168730371588410572529858816539530768268312696284115894273`, less than `2^254`. Thus Arrow 60.2.0's checked signed `i256` operations cover every legal prefix, independent of input order. This proves the helper's sum width only. Join-product consolidation, final output type/scale, casts, AVG division, and the complete G1 numeric matrix retain their separate proof and test obligations.

The pinned v1 aggregate narrows weighted contributions to i64 and formats decimal AVG through scaled i64 state, so it cannot meet this width. Its scale-2 sum and same-epoch cancellation regressions are adapted as raw integer expectations in [the owning tests](../../crates/rock-core/tests/numeric.rs). The tests also exercise out-of-i128 transient terms, equivalent permutations, invalid previous state, and the term limit. Independent review of the wide-integer bounds and the pinned upstream primitive is recorded in [#141](https://github.com/trickle-labs/rockstream2/issues/141).

Top-K requires enough information to replace a deleted winner. Its state is generally proportional to retained candidates, not just K. The first supported maintained form requires a deterministic complete ordering over distinguishable output rows; exact duplicate rows remain represented by multiplicity. A hidden stable row encoding may break otherwise unspecified ties only if this product rule is documented and fingerprinted. Users needing PostgreSQL-independent repeatability should provide a unique final sort key. General ranking/window functions can change many rows after one insertion; the planner reports that cost and may reject an unbounded frame under the selected budget.

### Time and recursion

Ordinary `NOW()` remains transaction-stable in ad hoc SQL and is rejected in a maintained view. PostgreSQL distinguishes transaction time from wall-clock functions; Rockstream should preserve that distinction. [S5] G5 temporal views instead depend on an explicit durable clock relation. Its monotone ticks, timer registrations, and expiration events are replayable. A recovery cannot re-evaluate historical rows against the current machine's clock. Timer coalescing is legal only when it preserves published boundaries and freshness policy.

Event-time windows specify whether late data corrects retained results, is rejected, or is durably routed to an error relation. A finalization watermark is a source/policy assertion; it does not prove that the world will never produce an older event. Finalization and retention must be visible in catalog metadata and `EXPLAIN`.

G5 begins recursion with a restricted, finite, positive set-valued fragment and an explicit fixed-point/termination contract. `UNION` and `UNION ALL` have different behavior; counting all paths through a cycle can diverge. PostgreSQL's recursive CTE evaluation rules are a useful compatibility reference, not an efficient incremental deletion algorithm. [S6] Deletions in recursive graphs require a qualified algorithm, such as a validated differential trace strategy or rederivation; naive support counts can preserve self-supporting cycles. Until deletion support qualifies, the capability is insert-only or rejects the view/source contract. Iteration, memory, and work limits stop a nonconvergent epoch before publication, preserving the last published result. Nested iteration timestamps stay inside the fixed-point scope; they do not escape as a second user-visible commit clock.

## 4. Compiler pipeline and typed interfaces

These are logical responsibilities of the eventual compiler, not mandatory separate IRs or frameworks. In G1, start with a small typed relational IR and directly lower it to a first-order incremental operator graph with a single scalar epoch; an independently authored batch interpreter evaluates the same relational meaning without sharing incremental rewrites or optimized expression code. Use concrete types and checked constructors, with explicit pre/post-state access and complete-epoch validation. Introduce further representations if they simplify an actual implementation, execution or verification need; do not require a separate IR per responsibility. P1.2 owns the pure semantic IR, validation, lowering laws and reference interpreter. P1.3 owns executable lowering and state and depends on the pure algebra; P1.4 binds SQL to that algebra without engine/storage dependencies.

**Preserve semantic seams, defer optimization machinery.** First-order is a strategy, not the definition of the query. Keep the typed relational structure (including join keys, aggregate arguments, group keys, and source bindings) available to lowering independently of physical state choices; preserve or derive the applicable enforced facts from the existing validated schema/source contracts rather than baking assumptions about uniqueness into kernels. Unknown facts cannot authorize a rewrite; no new constraint inference, enforcement or provenance subsystem is required. Compose concrete operators with explicit typed weighted-change, complete-epoch and pre/post-state semantics. Keep SQL binding and logical operator meaning independent of index layout and state ownership; start with plan-local indexes and direct keyed-access/aggregate-update functions. Fusion or specialization is fine when the same semantic and resource contracts remain verifiable; do not require materialized intermediate relations. A later sharing or factorization rule should be able to select a different lowering of the same relational meaning and compare against the first-order path and independent oracle. For example, W1-G's join and grouped reduction remain distinct logical operations even if executed together; a future eligible per-customer partial aggregation can exploit an enforced customer key without changing SQL binding or redefining arithmetic. This does not require G1 to implement that rule, a generic operator/state backend trait, arrangement registry, cost model, second physical IR, or a stable optimization API. Refactor concrete internals when a real alternative needs it; retain exact epoch/error, resource and recovery contracts.

| Stage | Output and invariant |
| --- | --- |
| Parse and bind | Typed names and stable IDs against an explicit schema (pinned catalog revision once durable); reject unsupported syntax, volatility, or semantic combinations early. |
| Relational IR | Pure bag semantics, explicit NULL and aggregate contracts, structural expression identity, source/dependency closure. Independent batch interpreter defines meaning. |
| Incremental lowering | Integration/differentiation, weighted linear operators, bilinear joins and reduce; add delay/threshold, explicit clock inputs and fixed-point scopes only when their capabilities require them. |
| State planning (as needed) | Logical arrangement requirements, ownership-independent identities, consumer cursors, retained-cut coverage, retention and recoverability classes, algorithm alternatives. |
| Physical execution | Vectorized kernels, explicit logical cut and pre/post-state access, resource bounds and complete-epoch output boundaries; later physical IR, partitioning, exchanges and spill/recompute when needed. |
| Deployment plan (as needed) | Executable tasks, graph generation, semantic and binary versions, durable state schemas, and recovery recipe. |

Illustrative later-gate type shape, not a current Rust API or a G1 field checklist:

```rust
struct RelType {
    schema: SchemaId,
    semantics: SemanticVersion,
    multiplicity: MultiplicityContract,
}
struct NodeContract {
    inputs: Vec<RelType>,
    output: RelType,
    time_domain: DomainId,
    determinism: Determinism,
    error_effects: ErrorEffects,
    state: Vec<ArrangementRequirement>,
    cost_class: UpdateCostClass,
}
enum StateRead { BeforeEpoch, AfterEpoch, PinnedCut(LogicalCut, VersionId) }
```

The actual semantic algebra remains small. `Arrange` changes representation, not relation meaning; `Exchange` changes placement, not meaning; `Integrate` and `Delay` make state/time dependence explicit. `Reduce` is a semantic operator with a specified batch interpretation, not an escape hatch for arbitrary imperative code. Fixed-point constructs cannot bypass termination or resource contracts.

Every admitted rewrite has explicit applicable preconditions: determinism, exact arithmetic, uniqueness/functional dependencies, collation equivalence, nullability, and multiplicity behavior. Constraints used for correctness must be enforced or certified from a trusted source contract. Observed uniqueness statistics are insufficient. Rewrites preserve both results and relevant error semantics. In G1, enforce these facts in types, checked constructors or ordinary lowering functions, with a proof sketch and independent positive and counterexample tests. No serialized IR, validation digest, generic rule registry or separate rewrite proof representation is required. When a later gate needs durable plan identity, persist the minimum sufficient versioned definition (for example SQL with stable bindings, schema/catalog revision, semantic/plan version and required state identity) and reconstruct/revalidate it, or store a versioned descriptor if reconstruction cannot prove compatibility. A persisted executable IR is not mandatory at any gate. Exact-parent recovery, deterministic meaning, selected strategy/state-schema compatibility and typed rejection of incompatible state are mandatory; never trust persisted executable plans or a digest alone.

### Executable strategy contracts

For selected alternative strategies (P3.7/P3.8), expose a small versioned, machine-readable contract with the facts required by planning, diagnostics and verification. Ordinary typed code and its emitted plan/diagnostics may supply this record; no separate rule registry or proof engine is required. This is neither a second rule engine nor a requirement to formalize every optimizer theorem. The record must distinguish facts that authorize a transformation from statistics that only estimate its cost. G1's direct first-order lowering uses the checked-code and independent-test contract above instead; its semantic obligations are the same.

| Contract field | Required content |
| --- | --- |
| Identity and eligibility | Stable rule/strategy ID and version, input pattern, semantic profile, supported capability combinations and qualification evidence. |
| Semantic conditions | Types, NULL/error/multiplicity laws, determinism and required keys/dependencies; how each condition is enforced or certified, its catalog/source scope, and when it must be revalidated. |
| State and time | Required arrangements/auxiliary state, pre/post-epoch access, retained-cut coverage, retraction behavior and complete recovery/replay obligations. |
| Resource conditions | Bounded work/state assumptions, affected-key/fanout limits where required, reservations, and the qualified fallback or explicit rejection when a bound cannot be met. |
| Evidence | Independent reference cases, satisfying and violating preconditions, minimized counterexamples, public-path/restart coverage and measured profiles; missing evidence remains visible. |

Once strategy selection records are adopted, an emitted plan records the selected contract versions and the facts satisfying them. Reconstruction or deserialization, replacement and relevant schema/constraint changes revalidate those facts before using the plan. Neither a digest, matching one sampled output nor equality at a single cut proves equivalence for future updates. Runtime same-cut verification complements the semantic argument and the historical/recovery checks. Statistics may rank semantically valid plans but cannot turn an unverified uniqueness assumption into a correctness condition.

The compiler separates semantic IDs from physical IDs. A change in worker placement or hash partition count does not create a different mathematical relation. A change in collation, filter expression, timezone semantics, or security interpretation does. This makes shared state possible without coupling correctness to worker lifetimes.

## 5. Algorithm portfolio and arrangement sharing

First-order delta execution is the mandatory baseline in G1–G3a. Eligible partial aggregation and factorization (F-IVM) are qualified independently in **G3b-F** as a bounded initial family with explicit algebraic side conditions, first-order semantic fallback, and matched lifetime benchmarks (including persistence and recovery). More general higher-order derivatives, multiway joins, recursion, and automated cost-model / adaptive plan replacement remain independently gated **G5** work. Every optimized algorithm must have a semantic fallback and a matched benchmark, or a clear capability rejection when no resource-safe fallback exists.

| Strategy | Admission condition | Material limit |
| --- | --- | --- |
| First-order indexed delta join | Qualified joins and versioned arrangements | One update may inherently produce a large output. |
| Partial aggregation/factorization | Proven distributivity, sufficient statistics, matching NULL/numeric semantics | Some groups or keys still have high fanout. |
| Higher-order IVM | Bounded auxiliary views and measured recurring benefit | Faster updates can require much larger persistent state. |
| Multiway/worst-case-optimal join | Qualified query shape and physical implementation | Better asymptotic bounds need not beat indexed binary joins on a given workload. |
| Localized recomputation | Explicit affected-key/partition bound and recoverable input | A fallback must not silently become a full unbounded database scan. |
| Recursive differential maintenance | Qualified recursive fragment and deletion algorithm | Termination and state growth remain workload dependent. |

A fixed, explicitly selected qualified factorization rule can ship before independent shared consumers, online isolation or a broad state-placement planner. It still records its eligibility facts, state bounds, recovery contract and first-order fallback/rejection in the ordinary plan and `EXPLAIN INCREMENTAL`. No generic optimizer framework is a prerequisite.

When multiple strategies are admitted, search a finite set of candidates, beginning with first-order execution and the bounded qualified factorization family. Cap candidate count, planning time/memory and proposed auxiliary state; record when search stops. Keep the best admissible candidate found, or reject when no qualified plan fits the resource contract. An incomplete search cannot claim global optimality, and a first-order fallback still needs its own admission checks. Higher-order or multiway candidates enter this set only after their separate capability gates; no universal auxiliary-view search is required for G3.

F-IVM research motivates maintaining hierarchies of auxiliary views and factorized payloads. Rockstream's choice of which patterns to implement is a product decision, not a claim to reproduce every research result. [S7]

For orders joined to customers and summed by region, maintain order sum and relevant counts by customer, then combine with customer-to-region rows. With an enforced unique customer key and exact arithmetic, moving a customer between regions can transfer the per-customer aggregate without scanning all historical orders. If customer keys have duplicates, correct multiplicities and sufficient statistics must be retained; the uniqueness-based shortcut is invalid. A filter on individual order attributes, DISTINCT aggregate, or later join can require a different factorization. Decimal overflow/rounding also constrains reassociation.

A reusable logical arrangement identity contains the normalized expression, input identities and lineage, time domain, schema, semantic version, equality/key expressions, collation, and security-sharing scope. Physical variants add partitioning, encoding, compression, and format version. A hash match is only an index into a catalog: full semantic descriptors must match before reuse, and a separate compatibility check verifies that the physical variant can satisfy the new consumer's retained-history and freshness requirements. Two views with different authorization policies cannot accidentally share a policy-dependent result. Shared physical input state is permitted only within an explicitly authorized isolation boundary.

**G3b-S baseline:** Share only among views explicitly placed in one atomic publication group with the same maintenance cadence and compatible retention contracts. Reuse still requires full semantic/security descriptors, lifecycle reference tracking, bounded state, exact restart and measured benefit against isolated state. All members accept the group's joint publication and quarantine boundary; the planner cannot merge independent groups merely to obtain reuse. A request for independent schedules or fault isolation uses separate arrangements until `G3b-I` qualifies.

**G3b-I extension:** Sharing does not imply identical freshness or infinite retention. Each consumer records its next required cut, retention protection, publication group, and maintenance policy. Shared arrangement progress can advance while a slower consumer reads retained older versions; unrelated groups do not acquire a common commit barrier merely through sharing. Explicit dependencies and atomically grouped publication still require compatible cuts. The planner may fork a physical arrangement when one consumer's retention, load, or availability requirements impose excessive cost on others. Slow consumers use a bounded history budget and may need to resnapshot after expiry. Dropping a view releases its references through the catalog lifecycle; it never directly deletes a shared trace. Differential Dataflow's arrangement abstraction supports indexed sharing as a useful precedent; durable multi-tenant sharing adds Rockstream-specific contracts. [S8]

### Optional shared-result maintenance and parameter lifting

Arrangement sharing reuses an intermediate indexed relation; common-subexpression elimination reuses equivalent computations; F-IVM rewrites eligible algebra to reduce maintenance work. Parameter lifting instead generalizes a family of parameter-specific results into a result relation with the parameter as a maintained dimension, then selects and projects the appropriate slice for each binding. The first experiment is explicit SQL: maintain `SELECT customer_id, order_id, status, total FROM orders`, then consume an authorized equality-key slice instead of maintaining one filtered view per customer. Compare against isolated first-order parameter-specific views at the same cuts, security, freshness and delivery contract. This requires neither automatic parameterized compilation nor G3b-F to consume a manually defined relation.

A selected automatic rewrite must establish, not infer from statistics, typed relational equivalence for every eligible binding and complete cut: predicate placement, grouping and empty-input initialization (a scalar COUNT returns zero on empty input while grouped COUNT can have no row), join multiplicities, DISTINCT and non-monotone/ordered operators, NULL/collation/coercions, numeric overflow and error/quarantine scope, authorization, tenant and lineage boundaries. Projecting away a routing key must preserve signed multiplicities, including duplicates and key-changing updates. An error for an unrequested key in a generalized relation must not silently change the observable failure contract of an isolated query. Limit eligibility or retain the isolated strategy when equivalence, error isolation or resources cannot be established.

Measure generalized state amplification, selectivity, skew, build/recovery, retained history, update and routing work, idle and churn cost versus the simplest complete isolated/manual baseline. Include counterexamples, independent typed bag comparison per binding at every relevant cut and restart; record eligibility/rejection and fallback in the ordinary strategy contract. Use P3.7/P3.1b for a named, bounded shared-result experiment only if selected; P3.8/G3b-F applies only to an actual eligible factorization rule. Do not conflate this experiment with the required G3b-S/F evidence or require G3b-I unless independently maintained schedules/history are used. General automatic lifting and arbitrary parameterized incremental queries remain later options, not prerequisites or public APIs.

## 6. Resource-aware placement, diagnostics, and G5 cost-model optimization

Use **deterministic, measurable rules**, scoped to the capability being adopted. A speculative monetary cost predictor is not a prerequisite; future workload parameters (update skew, failure frequency, sleep cycles) are unknown at `CREATE MATERIALIZED VIEW` time:

- **G3b-S sharing within one group/cadence:** Share an existing canonical arrangement when full semantic and security descriptors match and the new consumer is in the same publication group/cadence and its retention obligations fit within the shared arrangement's configured retention/memory budget. Independent publication or cadence requires `G3b-I`.
- **G3b-I explicit and rule-based isolation:** Isolate a consumer (via pinned snapshot, replay, exact-cut verification, and atomic binding cutover) when explicitly requested or when its retention window or lag exceeds the shared arrangement's configured budget, reserving peak coexistence capacity before starting.
- **G3b-F bounded eligible F-IVM (`P3.8`):** Apply a small catalog of algebraically verified join-aggregate factorization rules (checked against enforced uniqueness/nullability/numeric contracts) when the rule's preconditions hold and state bounds fit, retaining first-order IVM as the fallback.

Collect versioned, bounded runtime telemetry: update/delete rates, cardinality, key skew, output amplification, reuse count, state/history bytes, cache hit rate, object requests, and compaction debt.

`EXPLAIN INCREMENTAL` reports selected and considered strategies, contract/precondition decisions (distinguishing enforced keys from observed statistics), shared/reconstructed/persisted state, required indexes, expected update and output amplification, retention pins, exact/approximate status, and fallback/rejection conditions. Distinguish unavoidable output fanout from avoidable intermediate work, state maintenance, and remote-request amplification; label measured versus estimated values clearly. `ANALYZE` must explicitly opt in to a bounded sample or production telemetry; explanation never triggers unlimited backfill.

### G5 multi-term monetary cost advisor and online adaptive replacement

Once real production telemetry exists in **G5**, an optional **workload materialization advisor** (`P5.6`) may evaluate whole-workload cost over a planning horizon `H` (accounting for build, compute, retained state, object requests, network, compaction, recovery, cold catch-up, and transition overlap—with prices and units kept separate, shared benefits counted once, and uncertainty ranges exposed). Generating advice is read-only and never starts a build or alters catalog policy; explicit or automatic application requires hysteresis, minimum benefit, cooldown, peak transition budget reservation, catalog/constraint revalidation, and verified same-cut atomic cutover (`V`) with safe rollback tails. An adaptive experiment must never exhaust capacity needed by the active plan.

## 7. Execution and verification obligations

Vectorized kernels operate on bounded Arrow batches plus checked weights. Mutable state has one fenced owner at a time; operators return prepared effects to publication rather than committing independently. Memory reservation precedes allocation; high fanout yields cooperatively and spills under a plan budget. Exchange preserves run incarnation, schema, semantic version, epoch interval, plan/ownership/partition-map generations, and an explicit `AttemptId`. A retry of the same unpublished epoch gets a new attempt so delayed messages from abandoned work cannot enter its state. Within an attempt, edge/sender sequence identities detect duplicate delivery. In-flight messages count toward progress until processed or durably recoverable under the recovery protocol.

Timely's capability model is a useful foundation for proving when no further data can arrive at a logical time. [S9] Rockstream still needs its own bridge between computation progress and durable publication. A capability being dropped is not evidence that output objects were persisted.

| Obligation | Required evidence before promotion |
| --- | --- |
| Primitive law | Property tests over inserts, retractions, duplicates, NULLs, empty inputs, and checked boundary values; exact complete bags. |
| Rewrite | Preconditions exercised with both satisfying and violating cases; original and rewritten IR compared on the same histories. |
| Strategy admission | Contract/version mismatch, missing required constraint evidence and exhausted search/resource budgets reject or select a qualified fallback; favorable statistics never admit an invalid rewrite. |
| SQL reachability | Real public SQL through binding, planning, execution, persistence, restart, and response encoding. An internal Rust operator is insufficient. |
| Same-epoch join correctness | Both inputs change, including duplicate insert/delete cancellation and nonempty cross terms. |
| Nonlinear operators | Zero-crossing transitions, first/last matches, empty global aggregates, top-K replacement after deletions. |
| Logical MVCC | Exact answers at every advertised retained cut across different physical checkpoint intervals, compaction, crash, and slow-consumer catch-up; explicit failure at uncovered cuts. |
| Same-group sharing (G3b-S) | Full descriptor and group/cadence checks; lifecycle, restart, bounded state and measured benefit; rejection of independent-cadence attachment. |
| Shared scheduling (G3b-I) | Fast and scheduled consumers retain compatible cuts without a forced global barrier; bounded history, expiry/resnapshot, and deliberate duplication under SLO pressure. |
| Early factorization (G3b-F) | Grouped-join updates and deletes, enforced uniqueness violations, NULL/decimal limits, historical cuts, restart, and complete lifetime cost against first-order execution. |
| Time and recursion | No-data timer progress, replay after crash, late input policies, cyclic graphs, recursive deletions, limit exhaustion without partial publication. |
| Plan replacement | Exact cut alignment under concurrent writes, restart at each phase, old/new schema and subscription compatibility, rollback constraints. |
| Materialization advice | Stale recommendations revalidate before application; overlapping benefits are not double counted; peak transition and retained-history costs can reject an apparently cheaper steady-state plan; advisory inspection never starts a build or changes catalog/consumer policy. |

The batch interpreter, PostgreSQL oracle, production path, randomized histories, and recovery simulator each detect different failures. None alone is an end-to-end proof. Feature promotion requires the [qualification program](../planning/qualification.md), including resources and failure behavior alongside SQL results.

## Sources and evidence

Primary sources inspected on 2026-11-25. Statements about Rockstream 2 above are proposed contracts; references supply mathematical foundations, compatibility details, or evidence about existing code.

- **S1:** Budiu et al., [DBSP: Automatic Incremental View Maintenance for Rich Query Languages](https://docs.feldera.com/vldb23.pdf), PVLDB 2023, DOI 10.14778/3587136.3587137.
- **S2:** Apache DataFusion, [configuration settings](https://datafusion.apache.org/user-guide/configs.html) and [SQL reference](https://datafusion.apache.org/user-guide/sql/index.html). Pin a concrete release and settings during G0; these moving documentation pages are research references.
- **S3:** PostgreSQL, [aggregate functions](https://www.postgresql.org/docs/current/functions-aggregate.html).
- **S4:** Existing Rockstream at `d3f973a84f4263bedd6505039d7f469d4708c478`: [differentiation pass](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/crates/rockstream-diff/src/lib.rs), [pre-aggregation admission](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/crates/rockstream-plan/src/lib.rs), and [IVM design](https://github.com/trickle-labs/rockstream/blob/d3f973a84f4263bedd6505039d7f469d4708c478/IVM.md).
- **S5:** PostgreSQL, [date/time functions](https://www.postgresql.org/docs/current/functions-datetime.html).
- **S6:** PostgreSQL, [WITH and recursive queries](https://www.postgresql.org/docs/current/queries-with.html).
- **S7:** Kara, Nikolic, Olteanu, and Zhang, [F-IVM: Analytics over Relational Databases under Updates](https://arxiv.org/abs/2303.08583), 2023.
- **S8:** Differential Dataflow, [arrangements](https://timelydataflow.github.io/differential-dataflow/chapter_5/chapter_5.html).
- **S9:** Timely Dataflow, [creating operators and capabilities](https://timelydataflow.github.io/timely-dataflow/chapter_2/chapter_2_4.html).
