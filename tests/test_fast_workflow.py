"""Protect the reviewed Fast lanes, required commands and fail-closed gate."""
import itertools
import os
from pathlib import Path
import subprocess
import textwrap
import unittest

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / '.github/workflows/fast.yml'


class FastWorkflow(unittest.TestCase):
    def test_workflow_contract(self):
        workflow = '\n'.join(line for line in WORKFLOW.read_text(encoding='utf-8').splitlines()
                             if line.strip() and not line.lstrip().startswith('#')) + '\n'
        self.assertEqual(workflow, '''name: Fast checks
on:
  pull_request:
  push:
    branches: [main]
concurrency:
  group: ${{ github.workflow }}-${{ github.event_name == 'pull_request' && github.run_attempt == 1 && format('pr-{0}', github.event.pull_request.number) || format('run-{0}-{1}', github.run_id, github.run_attempt) }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' && github.run_attempt == 1 }}
permissions:
  contents: read
jobs:
  select:
    runs-on: ubuntu-latest
    timeout-minutes: 8
    outputs:
      mode: ${{ steps.scope.outputs.mode }}
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        timeout-minutes: 5
        with:
          persist-credentials: false
          fetch-depth: 2
      - name: Verify the Fast workflow and selector contracts
        timeout-minutes: 2
        run: |
          python3 -B tests/test_fast_workflow.py
          python3 -B tests/test_select_fast.py
      - name: Classify the exact integration revision
        id: scope
        timeout-minutes: 1
        run: |
          mode="$(python3 -B scripts/select-fast.py)" || mode=full
          case "$mode" in docs|full) ;; *) mode=full ;; esac
          echo "Fast scope: $mode"
          echo "mode=$mode" >> "$GITHUB_OUTPUT"
      - name: Install pinned Lychee
        timeout-minutes: 2
        shell: bash
        run: |
          archive=lychee-x86_64-unknown-linux-musl.tar.gz
          dir="$(mktemp -d "$RUNNER_TEMP/lychee.XXXXXX")"
          curl --fail --location --silent --show-error --max-time 60 --max-filesize 64000000 --output "$dir/$archive" "https://github.com/lycheeverse/lychee/releases/download/lychee-v0.24.2/$archive"
          echo "73657a111819a30c47c08352896796f23d64e4eb2b3ed39b6d32149241566fc5  $dir/$archive" | sha256sum --check --status
          tar -xzf "$dir/$archive" -C "$dir"
          echo "$dir/${archive%.tar.gz}" >> "$GITHUB_PATH"
      - name: Check Markdown and local links
        timeout-minutes: 3
        run: |
          python3 -B -m unittest discover -s tests -p 'docs_links_test.py'
          python3 -B scripts/check_doc_links.py
  engine:
    needs: select
    if: ${{ !cancelled() && (needs.select.result != 'success' || needs.select.outputs.mode != 'docs') }}
    runs-on: ubuntu-latest
    timeout-minutes: 25
    services:
      postgres:
        image: postgres:18.7@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328
        env:
          POSTGRES_PASSWORD: postgres
        ports:
          - 5432:5432
        options: >-
          --health-cmd "pg_isready -U postgres"
          --health-interval 10s
          --health-timeout 5s
          --health-retries 5
    env:
      PGHOST: 127.0.0.1
      PGPORT: 5432
      PGUSER: postgres
      PGPASSWORD: postgres
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        timeout-minutes: 5
        with:
          persist-credentials: false
      - name: Install pinned Rust toolchain
        id: install
        timeout-minutes: 5
        run: rustup toolchain install 1.100.1 --profile minimal --component rustfmt --component clippy
      - name: Verify PostgreSQL server version
        id: pg_version
        timeout-minutes: 1
        run: |
          psql -X -A -t -d postgres -c 'SHOW server_version'
          test "$(psql -X -A -t -d postgres -c 'SHOW server_version_num')" = 180007
      - name: Run fast checks
        id: fast_checks
        timeout-minutes: 10
        run: scripts/check-fast.sh
      - name: Test the standalone storage probe
        id: probe
        timeout-minutes: 20
        run: cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml
      - name: Run the local Silo smoke test
        id: silo
        timeout-minutes: 20
        run: scripts/check-silo.sh
      - name: Verify the Fast workflow contract
        if: always()
        timeout-minutes: 1
        run: python3 -B tests/test_fast_workflow.py
  fast:
    if: always()
    needs: [select, engine]
    runs-on: ubuntu-latest
    timeout-minutes: 2
    steps:
      - name: Require the selected checks
        env:
          MODE: ${{ needs.select.outputs.mode }}
          SELECTION_RESULT: ${{ needs.select.result }}
          ENGINE_RESULT: ${{ needs.engine.result }}
          CANCELLED: ${{ cancelled() }}
        shell: bash
        run: |
          test "$CANCELLED" = false
          test "$SELECTION_RESULT" = success
          case "$MODE:$ENGINE_RESULT" in
            docs:skipped)
              test "$GITHUB_EVENT_NAME" = pull_request
              test "$GITHUB_RUN_ATTEMPT" = 1
              echo "Documentation checks passed; engine baseline not applicable"
              ;;
            full:success)
              echo "Documentation checks and full engine baseline passed"
              ;;
            *)
              echo "Missing or unsuccessful required Fast evidence" >&2
              exit 1
              ;;
          esac
''')
        fast_script = (ROOT / 'scripts/check-fast.sh').read_text(encoding='utf-8')
        self.assertIn('cargo test --workspace --locked -- --skip p25_ --show-output', fast_script)
        self.assertIn('cargo test -p rock-runtime --locked p25_ -- --test-threads=1 --show-output', fast_script)
        self.assertEqual(fast_script.count('p25_ -- --test-threads=1 --show-output'), 1)
        self.assertIn('cargo test --workspace --locked --offline -- --skip p25_', fast_script)
        self.assertNotIn('Report local resource and ambiguous-write evidence', workflow)
        self.assertNotIn('Report durable fixed-delta measurements', workflow)

    def test_gate_result_matrix(self):
        gate = WORKFLOW.read_text().split('      - name: Require the selected checks\n', 1)[1]
        command = textwrap.dedent(gate.split('        run: |\n', 1)[1])
        for mode, select, engine, cancelled, event, attempt in itertools.product(
                ('docs', 'full', ''), ('success', 'failure', 'cancelled', 'skipped', ''),
                ('success', 'failure', 'cancelled', 'skipped', ''), ('true', 'false'),
                ('pull_request', 'push'), ('1', '2')):
            # Independent truth table: only successful selection plus exactly
            # the required job outcome counts. A partial rerun cannot certify docs.
            expected = (not (cancelled == 'true') and select == 'success' and
                        ((mode == 'full' and engine == 'success') or
                         (mode == 'docs' and engine == 'skipped' and
                          event == 'pull_request' and attempt == '1')))
            env = dict(os.environ, MODE=mode, SELECTION_RESULT=select, ENGINE_RESULT=engine,
                       CANCELLED=cancelled, GITHUB_EVENT_NAME=event, GITHUB_RUN_ATTEMPT=attempt)
            with self.subTest(mode=mode, select=select, engine=engine, cancelled=cancelled,
                              event=event, attempt=attempt):
                result = subprocess.run(['bash', '-eo', 'pipefail', '-c', command],
                                        env=env, capture_output=True, timeout=3)
                self.assertEqual(result.returncode == 0, expected)


if __name__ == '__main__':
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(FastWorkflow)
    if suite.countTestCases() != 2:
        raise SystemExit('expected exactly 2 Fast workflow regression tests')
    result = unittest.TextTestRunner().run(suite)
    raise SystemExit(not result.wasSuccessful())
