"""Mode-specific toolchain metadata for long runs."""

import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import longrun


class EnvironmentMetadata(unittest.TestCase):
    def run_mode(self, mode, missing_fuzz_tools=False):
        commands = []

        def output(command, _root):
            commands.append(command)
            if missing_fuzz_tools and command in (['rustc', '+nightly', '--version'], ['cargo', 'fuzz', '--version']):
                raise FileNotFoundError(command[0])
            return 'available'

        artifacts = {'cli': {'path': 'mock-cli'}, 'fuzz': {'path': 'mock-fuzz'}}
        with tempfile.TemporaryDirectory() as folder:
            args = SimpleNamespace(mode=mode, output=Path(folder) / 'evidence')
            result = {}
            with (
                patch('longrun.arguments', return_value=args),
                patch('longrun.process_identity', return_value={'boot_id': 'test-boot', 'start_ticks': 1}),
                patch('longrun.output', side_effect=output),
                patch('longrun.prepare', return_value=artifacts),
                patch('longrun.run_fuzz', return_value={}),
                patch('longrun.run_soak', return_value={}),
                patch('longrun.write_json', side_effect=lambda _path, value: result.update(value)),
                patch('longrun.signal.signal'),
                patch('builtins.print'),
            ):
                self.assertEqual(longrun.main(), 0, result.get('error'))
        return commands, result

    def test_soak_mode_does_not_require_fuzz_toolchains(self):
        commands, result = self.run_mode('soak', missing_fuzz_tools=True)
        self.assertNotIn(['rustc', '+nightly', '--version'], commands)
        self.assertNotIn(['cargo', 'fuzz', '--version'], commands)
        self.assertEqual(set(result['environment']), {'system', 'rust'})

    def test_fuzz_modes_keep_fuzz_toolchain_metadata(self):
        for mode in ('both', 'fuzz'):
            with self.subTest(mode=mode):
                commands, result = self.run_mode(mode)
                self.assertIn(['rustc', '+nightly', '--version'], commands)
                self.assertIn(['cargo', 'fuzz', '--version'], commands)
                self.assertEqual(set(result['environment']), {'system', 'rust', 'nightly', 'cargo_fuzz'})
