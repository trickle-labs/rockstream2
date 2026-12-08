"""Protect the small, unconditional Fast job; not a general YAML validator."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / '.github/workflows/fast.yml'


class FastWorkflow(unittest.TestCase):
    def setUp(self):
        # This deliberately checks the reviewed workflow layout with stdlib only.
        # A structural change needs review; comments and blank lines do not.
        self.workflow = '\n'.join(line for line in WORKFLOW.read_text(encoding='utf-8').splitlines()
                                  if line.strip() and not line.lstrip().startswith('#')) + '\n'

    def test_trigger_concurrency_and_job_contract(self):
        header, separator, _ = self.workflow.partition('    steps:\n')
        self.assertTrue(separator)
        self.assertEqual(header, '''name: Fast checks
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
        _, separator, body = self.workflow.partition('    steps:\n')
        self.assertTrue(separator)
        # Match complete steps, not fragments that can be followed by a ref,
        # shell, working-directory or other execution-changing override.
        steps = re.split(r'(?m)(?=^      - )', body)
        self.assertEqual(steps.pop(0), '')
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
        timeout-minutes: 5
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
        ]
        self.assertEqual([step for step in steps if step in required], required)
        # Allow ordinary bounded additional commands (e.g. G2 measurements)
        # without allowing a conditional, failure mask, or second job. Review
        # still checks what the commands actually do.
        for step in steps:
            if step not in required:
                self.assertRegex(step, r'\A      - name: [^\n]+\n'
                                 r'        timeout-minutes: [1-9][0-9]*\n'
                                 r'        run: [^\n]+\n\Z')


if __name__ == '__main__':
    unittest.main()
