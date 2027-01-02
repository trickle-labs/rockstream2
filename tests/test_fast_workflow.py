"""Protect reviewed CI lanes, required commands and fail-closed gates."""
import itertools
import os
from pathlib import Path
import subprocess
import tempfile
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
        timeout-minutes: 15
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
      - name: Reject canceled workflow
        if: cancelled()
        run: exit 1
      - name: Require the selected checks
        if: ${{ !cancelled() }}
        env:
          MODE: ${{ needs.select.outputs.mode }}
          SELECTION_RESULT: ${{ needs.select.result }}
          ENGINE_RESULT: ${{ needs.engine.result }}
        shell: bash
        run: |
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


    def test_extended_workflow_contracts(self):
        # Keep the existing triggers, stable job identities, pins and commands.
        # Only a successful first-attempt PR selection can exempt both steps.
        scope = """          fetch-depth: 2
      - name: Classify the exact integration revision
        if: ${{ github.event_name == 'pull_request' && github.run_attempt == 1 }}
        id: scope
        timeout-minutes: 1
        run: |
          mode="$(python3 -B scripts/select-fast.py)" || mode=full
          case "$mode" in docs|full) ;; *) mode=full ;; esac
          echo "Verification scope: $mode"
          echo "mode=$mode" >> "$GITHUB_OUTPUT"
"""
        expected = {
            'formal.yml': '''name: Formal verification
on:
  pull_request:
  push:
    branches: [main]
  workflow_dispatch:
permissions:
  contents: read
concurrency:
  group: ${{ github.workflow }}-${{ github.event_name == 'pull_request' && github.run_attempt == 1 && format('pr-{0}', github.event.pull_request.number) || format('run-{0}-{1}', github.run_id, github.run_attempt) }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' && github.run_attempt == 1 }}
jobs:
  proofs:
    runs-on: ubuntu-24.04
    timeout-minutes: 8
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          persist-credentials: false
''' + scope + '''      - name: Install Node 22.24.0
        if: ${{ steps.scope.outputs.mode != 'docs' }}
        uses: actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020 # v4.4.0
        with:
          node-version: 22.24.0
          check-latest: false
      - name: Install locked Quint
        if: ${{ steps.scope.outputs.mode != 'docs' }}
        working-directory: models/g2
        run: npm ci --ignore-scripts --no-audit --no-fund
      - name: Check induction, algebra, controls and replay fixtures
        if: ${{ steps.scope.outputs.mode != 'docs' }}
        run: |
          export JAVA_HOME="$JAVA_HOME_21_X64"
          export PATH="$JAVA_HOME/bin:$PWD/models/g2/node_modules/.bin:$PATH"
          export QUINT_HOME="$RUNNER_TEMP/quint"
          models/g2/check.sh --proofs-only
''',
            'advisories.yml': '''name: Rust advisories
on:
  pull_request:
  push:
    branches: [main]
  schedule:
    - cron: '21 4 * * 1'
  workflow_dispatch:
concurrency:
  group: ${{ github.workflow }}-${{ github.event_name == 'pull_request' && github.run_attempt == 1 && format('pr-{0}', github.event.pull_request.number) || format('run-{0}-{1}', github.run_id, github.run_attempt) }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' && github.run_attempt == 1 }}
permissions:
  contents: read
jobs:
  audit:
    runs-on: ubuntu-latest
    timeout-minutes: 30
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        with:
          persist-credentials: false
''' + scope + '''      - name: Install pinned advisory scanner
        if: ${{ steps.scope.outputs.mode != 'docs' }}
        timeout-minutes: 2
        shell: bash
        run: |
          release=cargo-audit-x86_64-unknown-linux-gnu-v0.22.2
          archive="$RUNNER_TEMP/$release.tgz"
          curl --fail --location --silent --show-error --max-time 60 --max-filesize 7000000 --output "$archive" "https://github.com/rustsec/rustsec/releases/download/cargo-audit/v0.22.2/$release.tgz"
          python3 -c 'import hashlib, sys; sys.exit("cargo-audit archive SHA-256 mismatch" if hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest() != sys.argv[2] else 0)' "$archive" ab28a1bdb54db4d5d8ad5981cf1f959410370b3d28250dbd35f6a44248620e39
          mkdir "$RUNNER_TEMP/audit-tool"
          tar -xzf "$archive" -C "$RUNNER_TEMP/audit-tool" --strip-components=1 "$release/cargo-audit"
          test -x "$RUNNER_TEMP/audit-tool/cargo-audit"
      - name: Audit all Cargo and npm lockfiles
        if: ${{ steps.scope.outputs.mode != 'docs' }}
        run: python3 scripts/audit-dependencies.py "$RUNNER_TEMP/audit-tool/cargo-audit"
''',

        }
        for filename, contract in expected.items():
            with self.subTest(workflow=filename):
                actual = (WORKFLOW.parent / filename).read_text(encoding='utf-8')
                actual = '\n'.join(line for line in actual.splitlines()
                                   if line.strip() and not line.lstrip().startswith('#')) + '\n'
                self.assertEqual(actual, contract)

    def test_scope_command_falls_back_to_full(self):
        # Exercise the actual shell snippets, including misleading stdout from
        # a failed selector. The real-Git tests separately verify classification.
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fake = root / 'python3'
            fake.write_text('#!/bin/sh\nprintf "%s\\n" "$FAKE_MODE"\nexit "$FAKE_EXIT"\n')
            fake.chmod(0o755)
            output = root / 'output'
            for filename in ('fast.yml', 'formal.yml', 'advisories.yml'):
                workflow = (WORKFLOW.parent / filename).read_text(encoding='utf-8')
                scope = workflow.split('      - name: Classify the exact integration revision\n', 1)[1]
                scope = scope.split('      - name: ', 1)[0]
                command = textwrap.dedent(scope.split('        run: |\n', 1)[1])
                for value, status, expected in (('docs', '0', 'docs'), ('full', '0', 'full'),
                                                ('docs', '1', 'full'), ('', '0', 'full'),
                                                ('unknown', '0', 'full'), ('docs\nfull', '0', 'full')):
                    with self.subTest(workflow=filename, value=value, status=status):
                        output.write_text('')
                        env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}",
                                   GITHUB_OUTPUT=str(output), FAKE_MODE=value, FAKE_EXIT=status)
                        result = subprocess.run(['bash', '-eo', 'pipefail', '-c', command],
                                                env=env, capture_output=True, timeout=3)
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(output.read_text(), f'mode={expected}\n')

    def test_gate_result_matrix(self):
        gate = WORKFLOW.read_text().split('      - name: Require the selected checks\n', 1)[1]
        command = textwrap.dedent(gate.split('        run: |\n', 1)[1])
        for mode, select, engine, event, attempt in itertools.product(
                ('docs', 'full', ''), ('success', 'failure', 'cancelled', 'skipped', ''),
                ('success', 'failure', 'cancelled', 'skipped', ''),
                ('pull_request', 'push'), ('1', '2')):
            # Independent truth table: only successful selection plus exactly
            # the required job outcome counts. A partial rerun cannot certify docs.
            expected = (select == 'success' and
                        ((mode == 'full' and engine == 'success') or
                         (mode == 'docs' and engine == 'skipped' and
                          event == 'pull_request' and attempt == '1')))
            env = dict(os.environ, MODE=mode, SELECTION_RESULT=select, ENGINE_RESULT=engine,
                       GITHUB_EVENT_NAME=event, GITHUB_RUN_ATTEMPT=attempt)
            with self.subTest(mode=mode, select=select, engine=engine,
                              event=event, attempt=attempt):
                result = subprocess.run(['bash', '-eo', 'pipefail', '-c', command],
                                        env=env, capture_output=True, timeout=3)
                self.assertEqual(result.returncode == 0, expected)


if __name__ == '__main__':
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(FastWorkflow)
    if suite.countTestCases() != 4:
        raise SystemExit('expected exactly 4 CI workflow regression tests')
    result = unittest.TextTestRunner().run(suite)
    raise SystemExit(not result.wasSuccessful())
