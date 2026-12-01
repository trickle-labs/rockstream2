# W1-G fixture

`transactions.csv` records each atomic epoch as ordered insertions (`1`) and
normalized preimages (`-1`); ids/customer ids are signed BIGINT values, and
amounts are integer cents corresponding to DECIMAL(18,2). `expected.csv` lists
the complete grouped result at each nonempty cut; cuts 0 and 4 have no rows.
Regions are non-null binary-collated text. See the canonical workload in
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

## Pinned donor join-only replay

The recorded [donor output](donor-join-actual.txt) is from original Rockstream
v1 commit `d3f973a84f4263bedd6505039d7f469d4708c478`, with its locked
`Cargo.lock` SHA-256 `89e9377b6e3cc6a5ad3f36e8fdb8ecf9e1cbe996a610578ccbce74be7dea53d4`,
using Rust 1.95.0 on aarch64 macOS. The original `JoinOp::process_epoch` emitted
weighted Int64 rows for each complete transaction; the adapter accumulated those
deltas and verified exact source preimages. `transactions.csv` SHA-256 was
`c3835ffd75bfa3ee3d388584e777d7b44404a52a19fe29261e15d7c821653680`.
The adapter SHA-256 was
`437cd9226f031db2eab151842f1011329fe2b56c9d4eba8883301b787bb9916d`.
The test binary SHA-256 in that run was
`7f0baccfb09d0a2bbcb57fa2b7f348f8aa686682f33d3092f5d3d0b6796464a0`.

The adapter maps `North` to 1 and `South` to 2, projects customers to
`(customer_id, region_code)` and orders to `(customer_id, amount_cents)`, and
preserves signed weights and epoch boundaries. Dropping order ID can create
identical rows; their multiplicities remain part of the bag. The [normalized
cut ledger](donor-join-cuts.csv) records the actual donor output; cuts 0 and 4
are empty. `python3 -B scripts/check-w1g-donor.py` compares the saved raw
transcript with that ledger. The G1 verification test independently reconstructs
raw source snapshots and compares complete bags with the ledger and accumulated
G1 emitted deltas at each cut. This is join-only evidence on an Int64 subset;
it does not qualify donor or G1 string, decimal, aggregate, or SQL semantics,
nor the full W1-G three-way comparison or W1 fixed-delta work ladder.

To reproduce the donor transcript without changing an existing donor checkout,
run from the Rockstream 2 repository root, with the pinned donor revision
available locally and Rust 1.95 installed:

```sh
FIXTURE_REPO=$(pwd)
DONOR_SOURCE=../rockstream3
DONOR_TMP=$(mktemp -d)
DONOR_BIN=$(dirname "$(rustup which --toolchain 1.95 cargo)")
git clone --no-hardlinks --no-checkout "$DONOR_SOURCE" "$DONOR_TMP/rockstream"
git -C "$DONOR_TMP/rockstream" checkout --detach d3f973a84f4263bedd6505039d7f469d4708c478
cp "$FIXTURE_REPO/fixtures/w1g/donor-join-replay.rs" "$DONOR_TMP/rockstream/crates/rockstream-ops/tests/w1g_join_replay.rs"
cp "$FIXTURE_REPO/fixtures/w1g/transactions.csv" "$DONOR_TMP/rockstream/crates/rockstream-ops/tests/w1g-transactions.csv"
(cd "$DONOR_TMP/rockstream" && PATH="$DONOR_BIN:$PATH" cargo test -p rockstream-ops --locked --test w1g_join_replay -- --nocapture > "$DONOR_TMP/actual.txt")
python3 -B scripts/check-w1g-donor.py "$DONOR_TMP/actual.txt"
```

The recorded run used `--offline` with already cached dependencies. A fresh
checkout may require a dependency bootstrap. No donor production dependency is
added to the Rockstream 2 workspace.
