"""Tests for running installed-artifact probes with the selected interpreter."""

import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import verify_installed_i18n


class InstalledArtifactTests(unittest.TestCase):
    def test_python_probe_preserves_the_selected_venv_interpreter(self):
        interpreter = Path('/venv/bin/python')
        expected = str(interpreter.absolute())
        completed = subprocess.CompletedProcess([], 0, stdout='', stderr='')

        with (
            patch.object(verify_installed_i18n, 'run', return_value=completed) as run,
            patch.object(sys, 'argv', ['verify_installed_i18n.py', '--python', str(interpreter)]),
            patch.object(Path, 'resolve', return_value=Path('/base/bin/python')),
        ):
            verify_installed_i18n.main()

        self.assertEqual(run.call_args.args[0][0], expected)


if __name__ == '__main__':
    unittest.main()
