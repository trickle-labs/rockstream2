#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
python3 -B -m unittest discover -s tests -p 'docs_links_test.py'
python3 -B scripts/check_doc_links.py
scripts/check-fast.sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml
scripts/check-silo.sh
