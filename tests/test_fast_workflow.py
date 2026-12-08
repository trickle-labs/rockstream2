"""Verify required fast workflow steps, pins, concurrency, and trigger discipline."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / '.github/workflows/fast.yml'


class FastWorkflow(unittest.TestCase):
    def setUp(self):
        self.workflow = WORKFLOW.read_text(encoding='utf-8')

    def test_required_steps_and_pins_run_unconditionally(self):
        self.assertEqual(self.workflow.count('    runs-on: ubuntu-latest\n'), 1)
        self.assertIn(
            '      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1\n'
            '        timeout-minutes: 5\n'
            '        with:\n'
            '          persist-credentials: false\n',
            self.workflow,
        )
        self.assertIn(
            '        id: install\n'
            '        timeout-minutes: 5\n'
            '        run: rustup toolchain install 1.100.1 --profile minimal --component rustfmt --component clippy\n',
            self.workflow,
        )
        self.assertIn(
            '        id: fast_checks\n'
            '        timeout-minutes: 5\n'
            '        run: scripts/check-fast.sh\n',
            self.workflow,
        )
        for name, step_id, command in (
            ('Test the standalone storage probe', 'probe', 'cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml'),
            ('Run the local Silo smoke test', 'silo', 'scripts/check-silo.sh'),
        ):
            with self.subTest(step=name):
                expected = (
                    f'      - name: {name}\n'
                    f'        id: {step_id}\n'
                    f'        timeout-minutes: 20\n'
                    f'        run: {command}\n'
                )
                self.assertIn(expected, self.workflow)
        self.assertNotIn('continue-on-error:', self.workflow)
        self.assertNotIn('\n        if:', self.workflow)

    def test_pr_trigger_avoids_metadata_churn_and_preserves_main_concurrency(self):
        self.assertIn('on:\n  pull_request:\n  push:\n    branches: [main]\n', self.workflow)
        for noisy_event in ('edited', 'labeled', 'unlabeled'):
            self.assertNotRegex(self.workflow, rf'\b{noisy_event}\b')
        self.assertIn(
            "  group: ${{ github.workflow }}-${{ github.event_name == 'pull_request' && github.run_attempt == 1 && format('pr-{0}', github.event.pull_request.number) || format('run-{0}-{1}', github.run_id, github.run_attempt) }}\n",
            self.workflow,
        )
        self.assertIn(
            "  cancel-in-progress: ${{ github.event_name == 'pull_request' && github.run_attempt == 1 }}\n",
            self.workflow,
        )


if __name__ == '__main__':
    unittest.main()
