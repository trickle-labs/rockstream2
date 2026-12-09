"""Protect the small, unconditional Fast workflow with stdlib assertions."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / '.github/workflows/fast.yml'


class FastWorkflow(unittest.TestCase):
    def setUp(self):
        # This deliberately checks the reviewed workflow layout. A structural
        # change needs review; comments and blank lines do not.
        self.workflow = '\n'.join(line for line in WORKFLOW.read_text(encoding='utf-8').splitlines()
                                  if line.strip() and not line.lstrip().startswith('#')) + '\n'
        self.header, separator, body = self.workflow.partition('    steps:\n')
        self.assertTrue(separator)
        self.steps = re.split(r'(?m)(?=^      - )', body)
        self.assertEqual(self.steps.pop(0), '')

    def test_trigger_concurrency_and_job_contract(self):
        self.assertEqual(self.header, '''name: Fast checks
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
  fast:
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
''')

    def test_required_steps_and_pins_run_unconditionally(self):
        required = [
            '''      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        timeout-minutes: 5
        with:
          persist-credentials: false
''',
            '''      - name: Install pinned Rust toolchain
        id: install
        timeout-minutes: 5
        run: rustup toolchain install 1.100.1 --profile minimal --component rustfmt --component clippy
''',
            '''      - name: Verify PostgreSQL server version
        id: pg_version
        timeout-minutes: 1
        run: |
          psql -X -A -t -d postgres -c 'SHOW server_version'
          test "$(psql -X -A -t -d postgres -c 'SHOW server_version_num')" = 180007
''',
            '''      - name: Run fast checks
        id: fast_checks
        timeout-minutes: 10
        run: scripts/check-fast.sh
''',
            '''      - name: Test the standalone storage probe
        id: probe
        timeout-minutes: 20
        run: cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml
''',
            '''      - name: Run the local Silo smoke test
        id: silo
        timeout-minutes: 20
        run: scripts/check-silo.sh
''',
            '''      - name: Verify the Fast workflow contract
        if: always()
        timeout-minutes: 1
        run: python3 -B tests/test_fast_workflow.py
''',
        ]
        g2_measurement = '''      - name: Report durable fixed-delta measurements
        timeout-minutes: 5
        run: cargo test --locked --offline -p rock-runtime durable_fixed_delta_io_is_separate_from_population_rebuild_and_oracle -- --nocapture
'''
        p25_measurement = '''      - name: Report local resource and ambiguous-write evidence
        timeout-minutes: 5
        run: cargo test --locked --offline -p rock-runtime p25_ -- --nocapture --test-threads=1
'''
        grouped_quarantine = ROOT / 'crates/rock-meta/src/durable.rs'
        if 'max_publication_groups' in grouped_quarantine.read_text(encoding='utf-8'):
            required = required[:4] + [g2_measurement, p25_measurement] + required[4:]
        self.assertEqual(self.steps, required)
        fast_script = (ROOT / 'scripts/check-fast.sh').read_text(encoding='utf-8')
        self.assertIn('cargo test --workspace --locked -- --skip p25_', fast_script)
        self.assertIn('cargo test -p rock-runtime --locked p25_ -- --test-threads=1', fast_script)
        self.assertIn('cargo test --workspace --locked --offline -- --skip p25_', fast_script)


if __name__ == '__main__':
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(FastWorkflow)
    if suite.countTestCases() != 2:
        raise SystemExit('expected exactly 2 Fast workflow regression tests')
    result = unittest.TextTestRunner().run(suite)
    raise SystemExit(not result.wasSuccessful())
