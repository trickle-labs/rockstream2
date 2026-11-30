#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
command -v docker >/dev/null || { echo 'Docker is required for the Silo check' >&2; exit 1; }
command -v curl >/dev/null || { echo 'curl is required for the Silo check' >&2; exit 1; }
cargo build --locked --manifest-path probes/g0-2/slate/Cargo.toml --bin g0-2-slate-probe
python3 probes/g0-2/silo_smoke.py probes/g0-2/slate/target/debug/g0-2-slate-probe
