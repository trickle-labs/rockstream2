# W1-G local donor comparison contract

This freezes a bounded, local **kernel correctness diagnostic** for #509 using
the existing W1-G fixture. It is not a performance result or a durable service
comparison. The same source transaction files and complete expected cuts are
used by the pinned v1 donor replay and the v2 in-memory `JoinCountEngine` test.

## Frozen workload and guarantees

- Source SQL: [`query.sql`](query.sql), the grouped customer/orders inner join
  with `COUNT(*)` and `SUM(amount)` by customer region.
- Inputs: [`transactions.csv`](transactions.csv), from empty state through
  source epochs 0–3; [`expected.csv`](expected.csv) names complete output cuts
  0–4. There are two customer IDs, at most four order IDs, two non-NULL region
  values and 13 normalized signed row records after the initial population.
  The four source epochs include customer-region moves, order-value changes,
  an order deletion and a new order; no random distribution, synthetic skew,
  fanout ladder or read-load generator is implied.
- Shared semantic subset: integer customer/order keys, region encoded as
  North/South, integer cents for the non-NULL amount values, signed retractions,
  and exact grouped count/sum at every complete cut. The v1 replay uses its
  native weighted `JoinOp` + `AggregateOp` and maps regions to integer codes;
  the v2 test uses the typed customer/orders plan and checks the independent
  batch evaluator as well as the frozen rows. This does not compare full SQL
  binders, general DECIMAL behavior, NULL handling, or the public API.
- Read/freshness: one local test thread, synchronous in-process execution, no
  concurrent client reads, and no freshness target.
- Durability/retention: none. Both are in-memory test executions; the five cuts
  are checked during the run only. No crash, restart, pinned-read, retention,
  or object-store guarantee is compared.
- Failure envelope: valid, complete fixture epochs and deterministic local
  execution only. No injected crash, ambiguous response, stale owner, resource
  exhaustion, cancellation, or retry behavior is included.
- Budget: one pinned-toolchain offline parity invocation per implementation
  after this contract was frozen; setup smokes and independent-review checks
  are recorded separately and are not comparison samples. No cloud/provider
  spend and no timing/throughput/cost claim. Earlier v1 source/fixture setup
  smokes were run before the contract freeze and produced no performance
  evidence. A failure is retained as a failure; this diagnostic does not widen
  limits or authorize retries into green.
- Frozen code/toolchains: donor source
  `d3f973a84f4263bedd6505039d7f469d4708c478` with its declared Rust/Cargo
  `1.95.0`; v2 source `684dfc3f87d78f808ee620554a4afabccbf13fb1` with its
  repository-pinned Rust/Cargo `1.100.1`. This is an output-equivalence
  diagnostic, so the different repository-pinned compilers are recorded and
  no timing comparison is attempted. Both runs use the same local arm64 macOS
  host, the frozen fixture, and offline locked dependencies.

## Reproduction

With the pinned v1 source checkout at
`d3f973a84f4263bedd6505039d7f469d4708c478`, copy `donor-count-sum-replay.rs`
to `crates/rockstream-ops/tests/w1g_join_count_sum_replay.rs`, and copy
`transactions.csv` and `expected.csv` to that test directory as
`w1g-transactions.csv` and `w1g-expected.csv`. Then run from the v1 checkout:

```sh
cargo test -p rockstream-ops --locked --offline --test w1g_join_count_sum_replay -- --nocapture
```

Run the v2 engine against the same fixture from the Rockstream2 repository:

```sh
cargo test -p rock-engine --locked --offline --test w1g_paired_runtime
```

The fixture's five complete expected cuts are the common comparison result. The
#507 local executable now consumes `transactions.csv` through its keyed SQL and
pgwire path and compares each published cut with `expected.csv` and the
independent W1-G oracle, including same-directory restart token reconciliation.
That makes the same workload reusable across the kernel and executable paths;
it does not yet cover deterministic pending publication, no-view startup,
local-state loss or provider/deployment lifecycle requirements. Keep this
kernel comparison separate from any equivalent-service claim.

## Recorded local result

On the local arm64 macOS runner, the pinned v1 test passed with Rust/Cargo
1.95.0 and the v2 test passed at main `684dfc3f87d78f808ee620554a4afabccbf13fb1`
with Rust/Cargo 1.100.1. Each command reported one passing test; the v1 test
printed these accumulated bags, and the v2 test independently asserted the
same complete cuts against the frozen rows and its batch evaluator:

```text
cut 0: {}
cut 1: {(1, 2, 3000): 1, (2, 1, 700): 1}
cut 2: {(2, 3, 3900): 1}
cut 3: {(1, 1, 600): 1, (2, 1, 2500): 1}
cut 4: {}
```

Fixture digests: `query.sql` `4848f1194fa3d5aad2cf89e5a07a93cffc3ddfd3d5ff25a84159ecaa3e6a39d3`,
`transactions.csv` `c3835ffd75bfa3ee3d388584e777d7b44404a52a19fe29261e15d7c821653680`,
`expected.csv` `ff73ea759d9999b3c20a0fdaf98882a4f7c0e927180f0390d1be316370347a9f`,
and donor adapter `c1dbef1eedf8c37f77d5f74b38adec9ea1e66987a4b804b15c00ed12aee656c6`.
These digests identify the exact inputs; the runs do not measure performance.

Independent review reran the v2 command above with Rust/Cargo 1.100.1 and
reported one passing test. This verifies the result independently; it is not an
additional comparison sample or a performance measurement.

## Explicit gaps

The pinned donor source is available and its W1-G replay is locally runnable,
but this comparison covers only the common in-memory integer-cent kernel
subset. It does not establish end-to-end v1/v2 cost or equivalent freshness,
durability, retention, read load, failure behavior, SQL support, or public
service guarantees. This is the existing synthetic W1-G fixture; no partner
workload or current-system result was available, and no user-benefit claim is
made. Next observation owner: #509 issue owner `grove`. Once the #507 public
path is runnable, record a named partner workload and current-system baseline
in the existing workload record, then extend this fixture comparison only
where their SQL and service contracts match. Do not count this diagnostic as
G3b qualification or partner evidence.
