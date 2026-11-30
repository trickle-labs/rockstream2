#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
command -v docker >/dev/null || { echo 'Docker is required for the Silo check' >&2; exit 1; }
command -v curl >/dev/null || { echo 'curl is required for the Silo check' >&2; exit 1; }
artifacts=$(mktemp)
trap 'rm -f "$artifacts"' EXIT HUP INT TERM
cargo build --locked --manifest-path probes/g0-2/slate/Cargo.toml --bin g0-2-slate-probe --message-format=json > "$artifacts"
binary=$(python3 -c '
import json, sys
with open(sys.argv[1]) as source:
    paths = [item["executable"] for line in source
             if (item := json.loads(line)).get("reason") == "compiler-artifact"
             and item.get("target", {}).get("name") == "g0-2-slate-probe"
             and item.get("executable")]
if len(paths) != 1:
    sys.exit("expected exactly one Cargo probe executable")
print(paths[0])
' "$artifacts")
python3 probes/g0-2/silo_smoke.py "$binary"
