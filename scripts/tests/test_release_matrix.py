import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from release_build import _artifact_from, assemble, verify_directory
from release_packaging import PackageError, build_manifest, write_manifest, write_sha256sums
from release_validation import validate_wheel_abi_matrix

WINDOWS = 'x86_64-pc-windows-msvc'
LINUX = 'x86_64-unknown-linux-gnu'
SOURCE = ['rs-mqtt-codec-0.1.0.crate', 'pyrs_mqtt-0.1.0.tar.gz']
WINDOWS_WHEELS = ['pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl', 'pyrs_mqtt-0.1.0-cp315-abi3.abi3t-win_amd64.whl']


class MatrixTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def inputs(self, names):
        directory = self.root / 'inputs'
        directory.mkdir(exist_ok=True)
        for name in names:
            (directory / name).write_bytes(b'artifact')
        return directory

    def runner(self, argv, **kwargs):
        return subprocess.CompletedProcess(argv, 0, json.dumps({'packages': [{'version': '0.1.0'}]}), '')

    def test_assemble_requires_both_abis_for_every_cli_target(self):
        inputs = self.inputs(SOURCE + WINDOWS_WHEELS + [f'mqtt-0.1.0-{WINDOWS}.zip', f'mqtt-0.1.0-{LINUX}.tar.gz'])
        with patch('release_build.verify_python_artifacts'), patch(
            'release_build._verify_cli_archive'
        ), self.assertRaisesRegex(PackageError, 'linux.*wheel|wheel.*linux'):
            assemble(self.root, [inputs], self.root / 'output', runner=self.runner)
        self.assertFalse((self.root / 'output').exists())

    def test_verify_rejects_a_manifest_without_cli_archives(self):
        directory = self.inputs(SOURCE + WINDOWS_WHEELS)
        artifacts = [_artifact_from(path, '0.1.0') for path in directory.iterdir()]
        write_manifest(directory / 'release-manifest.json', build_manifest(artifacts, '0.1.0'))
        write_sha256sums(directory, [item.filename for item in artifacts] + ['release-manifest.json'])
        with patch('release_build.verify_python_artifacts'), self.assertRaisesRegex(PackageError, 'CLI archive'):
            verify_directory(self.root, directory)

    def test_wheel_abis_cannot_be_split_across_platforms(self):
        wheels = [Path(WINDOWS_WHEELS[0]), Path('pyrs_mqtt-0.1.0-cp315-abi3.abi3t-manylinux_2_34_x86_64.whl')]
        with self.assertRaisesRegex(PackageError, 'win_amd64.*free-threaded|free-threaded.*win_amd64'):
            validate_wheel_abi_matrix(wheels)

    def test_assemble_rejects_a_missing_expected_target(self):
        inputs = self.inputs(SOURCE + WINDOWS_WHEELS + [f'mqtt-0.1.0-{WINDOWS}.zip'])
        with self.assertRaisesRegex(PackageError, f'missing=.*{LINUX}'):
            assemble(self.root, [inputs], self.root / 'output', runner=self.runner, expected_targets=[WINDOWS, LINUX])
        self.assertFalse((self.root / 'output').exists())

    def test_complete_linux_and_windows_matrix_accepts_manylinux_aliases(self):
        linux_wheels = [
            'pyrs_mqtt-0.1.0-cp39-abi3-manylinux_2_17_x86_64.manylinux2014_x86_64.whl',
            'pyrs_mqtt-0.1.0-cp315-abi3.abi3t-manylinux_2_17_x86_64.manylinux2014_x86_64.whl',
        ]
        inputs = self.inputs(
            SOURCE + WINDOWS_WHEELS + linux_wheels + [f'mqtt-0.1.0-{WINDOWS}.zip', f'mqtt-0.1.0-{LINUX}.tar.gz']
        )
        output = self.root / 'output'
        with patch('release_build.verify_python_artifacts'), patch('release_build._verify_cli_archive'):
            assemble(self.root, [inputs], output, runner=self.runner, expected_targets=[WINDOWS, LINUX])
            self.assertTrue(verify_directory(self.root, output, expected_targets=[WINDOWS, LINUX]))

    def test_a_mislabelled_cli_target_is_rejected(self):
        inputs = self.inputs(SOURCE + WINDOWS_WHEELS + [f'mqtt-0.1.0-{LINUX}.tar.gz'])
        with self.assertRaisesRegex(PackageError, 'linux.*wheel'):
            assemble(self.root, [inputs], self.root / 'output', runner=self.runner)


if __name__ == '__main__':
    unittest.main()
