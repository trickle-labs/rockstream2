#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

usage() {
    printf '%s\n' 'Usage: scripts/check-fast.sh [all|semantic|workspace|probe-python|postgres]' \
        '  all          Full existing fast baseline (default)' \
        '  semantic     Offline workspace tests and independent cross-term control' \
        '  workspace    Workspace formatting, lint, tests and contract checks' \
        '  probe-python Python storage-probe tests' \
        '  postgres     Real PostgreSQL W1-G oracle'
}

run() {
    printf '\n==> %s\n' "$*"
    time -p "$@"
}

workspace_rust() {
    run cargo fmt --all -- --check
    run cargo clippy --workspace --all-targets --locked -- -D warnings
    # Keep process-RLIMIT profiles out of the parallel workspace test load.
    # Show reports from these executions so CI does not rerun them for output.
    run cargo test --workspace --locked -- --skip p25_ --show-output
    run cargo test -p rock-cli \
        --features test-publication-gate --locked --offline \
        --test local_quickstart \
        local_w1g_recovers_accepted_input_after_sigkill_before_publication \
        -- --test-threads=1 --show-output
    run cargo test -p rock-runtime --locked p25_ -- --test-threads=1 --show-output
}

workspace_python() {
    # The offline Cargo fixtures resolve dependencies for all targets.
    run cargo fetch --locked
    run python3 -B scripts/native_replacement_tests.py
    run python3 -B -m unittest discover -s scripts -p 'native_lifecycle*_tests.py'
    run python3 -B -m unittest discover -s scripts -p 'native_ms130*_tests.py'
    run python3 -B -m unittest discover -s scripts -p 'native_ms140*_tests.py'
    run python3 -B -m unittest discover -s scripts -p 'native_ms145*_tests.py'
    run python3 -B -m unittest discover -s scripts -p 'native_ms147*_tests.py'
    run python3 -B -m unittest discover -s scripts -p 'native_ms148*_tests.py'
    run python3 -B -m unittest discover -s scripts -p 'native_ms151_compare_tests.py'
    run python3 -B -m unittest discover -s evidence/ms120 -p '*_tests.py'
    run python3 -B -m unittest discover -s evidence/ms130 -p test_summary.py
    run python3 -B -m unittest discover -s evidence/ms140 -p '*tests.py'
    run python3 -B -m unittest discover -s evidence/ms145 -p '*test*.py'
    run python3 -B -m unittest discover -s evidence/ms147 -p '*test*.py'
    run python3 -B -m unittest discover -s tests -p 'test_*.py'
}

probe_python() {
    run python3 -B -m unittest discover -s probes/g0-2 -p 'test_*.py'
}

workspace_contracts() {
    run python3 scripts/check-dependencies.py
    run python3 scripts/check-cross-term.py
}

postgres() {
    run python3 scripts/check-postgres.py
}

if [ "$#" -gt 1 ]; then
    usage >&2
    exit 2
fi
case "${1-all}" in
    all)
        # Preserve the full baseline and its original fail-fast ordering.
        workspace_rust
        workspace_python
        probe_python
        workspace_contracts
        postgres
        ;;
    semantic)
        run cargo test --workspace --locked --offline -- --skip p25_
        run python3 scripts/check-cross-term.py
        ;;
    workspace)
        workspace_rust
        workspace_python
        workspace_contracts
        ;;
    probe-python) probe_python ;;
    postgres) postgres ;;
    -h|--help) usage ;;
    *) usage >&2; exit 2 ;;
esac
