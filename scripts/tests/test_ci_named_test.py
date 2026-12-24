"""A named CI gate must execute a passing test, not merely exit successfully."""

import contextlib
import importlib.util
import io
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

PATH = Path(__file__).resolve().parents[1] / 'ci_named_test.py'
SPEC = importlib.util.spec_from_file_location('ci_named_test', PATH)
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)


class NamedTestGateTests(unittest.TestCase):
    def invoke(self, output, code=0):
        result = subprocess.CompletedProcess([], code, output, '')
        with patch.object(gate.subprocess, 'run', return_value=result):
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                return gate.run_test('rs-mqtt-broker', 'production_guard_')

    def test_zero_matches_fails_even_when_cargo_succeeds(self):
        self.assertEqual(self.invoke('test result: ok. 0 passed; 0 failed; 0 ignored;'), 1)

    def test_ignored_only_is_not_a_passing_gate(self):
        self.assertEqual(self.invoke('test result: ok. 0 passed; 0 failed; 1 ignored;'), 1)

    def test_compilation_or_test_failure_propagates(self):
        self.assertEqual(self.invoke('test result: FAILED. 1 passed; 1 failed;', 101), 101)

    def test_executed_success_passes(self):
        self.assertEqual(self.invoke('test result: ok. 6 passed; 0 failed; 0 ignored;'), 0)
