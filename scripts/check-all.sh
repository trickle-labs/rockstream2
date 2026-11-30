#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
scripts/check-fast.sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml
scripts/check-silo.sh
