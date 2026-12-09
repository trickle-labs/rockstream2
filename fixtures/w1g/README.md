# W1-G fixture

`transactions.csv` records each atomic epoch as ordered insertions (`1`) and
normalized preimages (`-1`); ids/customer ids are signed BIGINT values, and
amounts are integer cents corresponding to DECIMAL(18,2). `expected.csv` lists
the complete grouped result at each nonempty cut; cuts 0 and 4 have no rows.
Regions are non-null binary-collated text. [query.sql](query.sql) is the original
SQL submitted to both the G1 binder and PostgreSQL. See the canonical workload in
[implementation start](../../docs/planning/implementation-start.md#2-canonical-golden-workload-w1-g).

For this fixture, sums use exact integer cents and SQL `numeric` aggregation;
counts use BIGINT. Every amount is within DECIMAL(18,2), and every count and sum
is within signed 64-bit cents. This is not the full G1/G2 numeric type matrix.
The batch oracle recomputes joins from current source relations at each cut;
PostgreSQL independently evaluates the SQL against the same inputs and frozen
expected rows. Neither implements the incremental kernel. The cross-term
negative control runs a deliberately incomplete incremental join and verifies
that it differs from batch evaluation at cut 2.

The PostgreSQL oracle rejects transaction epochs outside 0–3 and expected cuts
outside 0–4 before executing SQL, so no fixture row is silently omitted.

The bounded, kernel-only v1/v2 comparison contract and its local exact-cut
results are recorded in [comparison-contract.md](comparison-contract.md). It
does not claim durable service parity or performance benefit.

The #507 local executable quickstart also replays `transactions.csv` through
pgwire and checks each published cut against `expected.csv` and the independent
W1-G oracle, including same-directory restart. This shares the fixture across
kernel and executable diagnostics; pending/no-view, local-state-loss, provider
and deployment lifecycle evidence remains in #507.

The [paired reference test](../../crates/rock-algebra/tests/w1g_count_sum.rs)
compares every reconstructed batch cut against the handwritten expected rows and
[captured donor cut lines](donor-count-sum-cuts.txt). Those lines are the `cut`
lines from a run of [this adapter](donor-count-sum-replay.rs) using original
Rockstream v1 `JoinOp` and `AggregateOp` at commit
`d3f973a84f4263bedd6505039d7f469d4708c478`, Rust 1.95.0, and the donor's locked
dependencies. It maps North/South to 1/2 and represents non-NULL amounts in
integer cents; it does not establish SQL, general decimal or NULL compatibility.
The adapter, transactions and expected fixtures have SHA-256 values
`c1dbef1eedf8c37f77d5f74b38adec9ea1e66987a4b804b15c00ed12aee656c6`,
`c3835ffd75bfa3ee3d388584e777d7b44404a52a19fe29261e15d7c821653680`, and
`ff73ea759d9999b3c20a0fdaf98882a4f7c0e927180f0390d1be316370347a9f`;
the full captured stdout SHA-256 is
`601a21b46d61d361b02c09b56a3fe422783e93414b490545631ca3d87c4b9605`.

To reproduce in a disposable checkout with the pinned donor available at
`../rockstream3` and Rust 1.95 installed:

```sh
FIXTURE_REPO=$(pwd)
DONOR_TMP=$(mktemp -d)
DONOR_BIN=$(dirname "$(rustup which --toolchain 1.95 cargo)")
git clone --no-hardlinks --no-checkout ../rockstream3 "$DONOR_TMP/rockstream"
git -C "$DONOR_TMP/rockstream" checkout --detach d3f973a84f4263bedd6505039d7f469d4708c478
cp "$FIXTURE_REPO/fixtures/w1g/donor-count-sum-replay.rs" "$DONOR_TMP/rockstream/crates/rockstream-ops/tests/w1g_join_count_sum_replay.rs"
cp "$FIXTURE_REPO/fixtures/w1g/transactions.csv" "$DONOR_TMP/rockstream/crates/rockstream-ops/tests/w1g-transactions.csv"
cp "$FIXTURE_REPO/fixtures/w1g/expected.csv" "$DONOR_TMP/rockstream/crates/rockstream-ops/tests/w1g-expected.csv"
(cd "$DONOR_TMP/rockstream" && PATH="$DONOR_BIN:$PATH" cargo test -p rockstream-ops --locked --offline --test w1g_join_count_sum_replay -- --nocapture > "$DONOR_TMP/actual.txt")
rg '^cut [0-4]:' "$DONOR_TMP/actual.txt" > "$DONOR_TMP/cuts.txt"
diff -u "$FIXTURE_REPO/fixtures/w1g/donor-count-sum-cuts.txt" "$DONOR_TMP/cuts.txt"
```

Offline reproduction requires cached dependencies. The donor uses i64 count and
sum and does not establish the wider paired-reference numeric envelope. The
comparison covers the typed batch reference. The SQL-bound comparison uses the
same frozen cuts and PostgreSQL; these fixtures are one evidence asset in the accepted G1 record at the [exact baseline](../../VERIFICATION.md#g1-maintainer-acceptance-and-baseline).

The [join-only donor capture](donor-join-actual.txt) and
[normalized cuts](donor-join-cuts.csv) were recovered from PR #196, head
`4500dd0976c819ddcd6ff982786d17e92eee92b7`. Its
[adapter](donor-join-replay.rs) ran the same pinned donor revision and fixture
with Rust 1.95.0 on aarch64 macOS. The donor lockfile SHA-256 was
`89e9377b6e3cc6a5ad3f36e8fdb8ecf9e1cbe996a610578ccbce74be7dea53d4`,
the adapter SHA-256 was
`437cd9226f031db2eab151842f1011329fe2b56c9d4eba8883301b787bb9916d`,
and the original recorded stdout SHA-256 was
`cd2ea9dd3e9eb86d86f1c23f8b5c874931de97d7c15f8af9307a8610964b51b6`.
The retained capture removes one trailing blank line; its SHA-256 is
`9f05593522e8d12bcca6e3fce347b381cd1b89be01a175fc12983e3b35bbc405`.
The adapter maps regions to integers and amounts to cents, and drops order IDs;
this is a non-NULL Int64 join subset, not string, decimal or SQL conformance.
The current test verifies the captured lines against the normalized cuts, raw
source snapshots, the batch interpreter and accumulated incremental deltas.
The join API exposes no constructor output; it checks an empty epoch first and
then replays the four recorded epochs with a one-epoch offset. The captured donor
output is historical; this recovery does not claim a fresh donor execution.
To reproduce it, use the disposable pinned checkout prepared above, copy
`donor-join-replay.rs` to `crates/rockstream-ops/tests/w1g_join_replay.rs`,
and run `cargo test -p rockstream-ops --locked --offline --test w1g_join_replay -- --nocapture`.
Compare its `cut` lines with the recorded capture.
