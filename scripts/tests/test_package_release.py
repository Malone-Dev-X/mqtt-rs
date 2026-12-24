import json
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from package_release import build_release
from release_build import PackageError, _copy_python_sources, _stage_for, assemble, run_command, workspace_version
from release_validation import create_cli_archive, validate_artifact_filename


class PackageReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_run_command_preserves_argv_and_reports_stderr(self):
        calls = []

        def runner(*args, **kwargs):
            calls.append((args, kwargs))
            return subprocess.CompletedProcess(args[0], 0, 'ok\n', '')

        self.assertEqual(run_command(['tool', 'path with spaces', '--flag'], self.root, runner=runner), 'ok\n')
        self.assertEqual(calls[0][0][0], ['tool', 'path with spaces', '--flag'])
        self.assertIs(calls[0][1]['shell'], False)
        self.assertTrue(calls[0][1]['capture_output'])
        self.assertTrue(calls[0][1]['text'])

    def test_run_command_raises_with_stderr_on_failure(self):
        def runner(*args, **kwargs):
            return subprocess.CompletedProcess(args[0], 17, '', 'compiler failed\n')

        with self.assertRaisesRegex(PackageError, 'compiler failed'):
            run_command(['tool'], self.root, runner=runner)

    def test_workspace_version_requires_one_shared_version(self):
        calls = []

        def runner(argv, **kwargs):
            calls.append(argv)
            metadata = {
                'packages': [{'name': 'rs-mqtt-a', 'version': '0.1.0'}, {'name': 'rs-mqtt-b', 'version': '0.1.0'}]
            }
            return subprocess.CompletedProcess(argv, 0, json.dumps(metadata), '')

        self.assertEqual(workspace_version(self.root, runner=runner), '0.1.0')
        self.assertEqual(calls[0], ['cargo', 'metadata', '--format-version', '1', '--no-deps'])

        def mismatched(argv, **kwargs):
            metadata = {'packages': [{'version': '0.1.0'}, {'version': '0.2.0'}]}
            return subprocess.CompletedProcess(argv, 0, json.dumps(metadata), '')

        with self.assertRaisesRegex(PackageError, 'multiple package versions'):
            workspace_version(self.root, runner=mismatched)

    def test_cli_archive_contains_only_expected_files(self):
        stage = self.root / 'stage'
        stage.mkdir()
        for name, content in {
            'mqtt.exe': b'binary',
            'README.md': b'readme',
            'LICENSE': b'license',
            'CHANGELOG.md': b'changelog',
        }.items():
            (stage / name).write_bytes(content)

        with patch('release_validation.subprocess.run') as run:
            run.return_value = subprocess.CompletedProcess([], 0, 'mqtt 0.1.0\n', '')
            archive = create_cli_archive(stage, self.root / 'dist', '0.1.0', 'x86_64-pc-windows-msvc')
            self.assertEqual(run.call_count, 2)

        with zipfile.ZipFile(archive) as bundle:
            self.assertEqual(
                sorted(bundle.namelist()),
                [
                    'mqtt-0.1.0-x86_64-pc-windows-msvc/CHANGELOG.md',
                    'mqtt-0.1.0-x86_64-pc-windows-msvc/LICENSE',
                    'mqtt-0.1.0-x86_64-pc-windows-msvc/README.md',
                    'mqtt-0.1.0-x86_64-pc-windows-msvc/mqtt.exe',
                ],
            )

    def test_cli_archive_rejects_unexpected_files(self):
        stage = self.root / 'stage'
        stage.mkdir()
        for name in ('mqtt', 'README.md', 'LICENSE', 'CHANGELOG.md', 'debug.log'):
            (stage / name).write_bytes(b'x')

        with self.assertRaisesRegex(PackageError, 'debug.log'):
            create_cli_archive(stage, self.root / 'dist', '0.1.0', 'x86_64-unknown-linux-gnu')

    def test_cli_archive_rejects_nested_entries(self):
        stage = self.root / 'stage'
        stage.mkdir()
        for name in ('mqtt.exe', 'README.md', 'LICENSE', 'CHANGELOG.md'):
            (stage / name).write_bytes(b'x')
        (stage / 'nested').mkdir()

        with patch('release_validation.subprocess.run') as run:
            run.return_value = subprocess.CompletedProcess([], 0, 'mqtt 0.1.0\n', '')
            with self.assertRaisesRegex(PackageError, 'nested'):
                create_cli_archive(stage, self.root / 'dist', '0.1.0', 'x86_64-pc-windows-msvc')

    def test_artifact_filename_version_must_match_workspace(self):
        validate_artifact_filename(Path('pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl'), 'wheel', '0.1.0')

        with self.assertRaisesRegex(PackageError, 'version'):
            validate_artifact_filename(Path('pyrs_mqtt-0.2.0-cp39-abi3-win_amd64.whl'), 'wheel', '0.1.0')

    def test_wheel_metadata_requires_distribution_contract(self):
        from release_validation import verify_wheel_metadata

        wheel = self.root / 'pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl'
        metadata = (
            'Metadata-Version: 2.4\nName: pyrs-mqtt\nVersion: 0.1.0\nRequires-Python: >=3.9\n'
            'License-Expression: MIT\nProvides-Extra: test\n\nMQTT Python package.\n'
        )
        with zipfile.ZipFile(wheel, 'w') as archive:
            archive.writestr('pyrs_mqtt-0.1.0.dist-info/METADATA', metadata)
            archive.writestr('pyrs_mqtt-0.1.0.dist-info/licenses/LICENSE', b'MIT')
        verify_wheel_metadata(wheel, '0.1.0')

        with zipfile.ZipFile(wheel, 'w') as archive:
            archive.writestr('pyrs_mqtt-0.1.0.dist-info/METADATA', metadata.replace('>=3.9', '>=3.10'))
            archive.writestr('pyrs_mqtt-0.1.0.dist-info/licenses/LICENSE', b'MIT')
        with self.assertRaisesRegex(PackageError, 'Requires-Python'):
            verify_wheel_metadata(wheel, '0.1.0')

    def test_catalog_validation_only_checks_the_localization_crate(self):
        from release_validation import verify_python_artifacts

        crates = [self.root / 'rs-mqtt-codec-0.1.0.crate', self.root / 'rs-mqtt-i18n-0.1.0.crate']
        for crate in crates:
            crate.write_bytes(b'crate')
        result = subprocess.CompletedProcess([], 0, '', '')
        with patch('release_validation.subprocess.run', return_value=result) as run:
            verify_python_artifacts(Path(__file__).resolve().parents[2], '0.1.0', None, [], crates)

        command = run.call_args.args[0]
        self.assertEqual(command[command.index('--crate') + 1], str(crates[1]))
        self.assertNotIn(str(crates[0]), command)

    def test_wheel_set_requires_both_supported_abi_families(self):
        from release_validation import validate_wheel_abi_matrix

        ordinary = Path('pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl')
        free_threaded = Path('pyrs_mqtt-0.1.0-cp315-abi3.abi3t-win_amd64.whl')
        validate_wheel_abi_matrix([ordinary, free_threaded])

        with self.assertRaisesRegex(PackageError, 'free-threaded'):
            validate_wheel_abi_matrix([ordinary])

    def test_cli_archive_uses_tar_gz_for_unix_target(self):
        import tarfile

        stage = self.root / 'unix-stage'
        stage.mkdir()
        for name in ('mqtt', 'README.md', 'LICENSE', 'CHANGELOG.md'):
            (stage / name).write_bytes(b'file')
        result = subprocess.CompletedProcess([], 0, 'mqtt 0.1.0\n', '')
        with patch('release_validation.subprocess.run', return_value=result):
            archive_path = create_cli_archive(stage, self.root / 'unix-dist', '0.1.0', 'x86_64-unknown-linux-gnu')
        self.assertTrue(archive_path.name.endswith('.tar.gz'))
        with tarfile.open(archive_path, 'r:gz') as archive:
            self.assertEqual(len(archive.getmembers()), 4)

    def test_cli_archives_are_stable_when_source_mtimes_change(self):
        for target, binary in (('x86_64-pc-windows-msvc', 'mqtt.exe'), ('x86_64-unknown-linux-gnu', 'mqtt')):
            stage = self.root / target
            stage.mkdir()
            for name in (binary, 'README.md', 'LICENSE', 'CHANGELOG.md'):
                (stage / name).write_bytes(b'file')
            result = subprocess.CompletedProcess([], 0, 'mqtt 0.1.0\n', '')
            with patch('release_validation.subprocess.run', return_value=result):
                first = create_cli_archive(stage, self.root / f'{target}-one', '0.1.0', target)
                os.utime(stage / binary, (2_000_000_000, 2_000_000_000))
                second = create_cli_archive(stage, self.root / f'{target}-two', '0.1.0', target)
            self.assertEqual(first.read_bytes(), second.read_bytes())

    def test_assemble_rejects_nested_input_entries(self):
        input_dir = self.root / 'input'
        input_dir.mkdir()
        (input_dir / 'nested').mkdir()

        def runner(argv, **kwargs):
            metadata = {'packages': [{'name': 'rs-mqtt-a', 'version': '0.1.0'}]}
            return subprocess.CompletedProcess(argv, 0, json.dumps(metadata), '')

        with self.assertRaisesRegex(PackageError, 'nested folders'):
            assemble(self.root, [input_dir], self.root / 'output', runner=runner)

    def test_failed_staging_removes_new_empty_output_directory(self):
        output = self.root / 'output'

        with self.assertRaisesRegex(RuntimeError, 'failed build'), _stage_for(output):
            raise RuntimeError('failed build')

        self.assertFalse(output.exists())

    def test_failed_top_level_build_leaves_no_output_directory(self):
        output = self.root / 'release-dist'
        with patch('package_release.build_shared', side_effect=PackageError('build failed')), self.assertRaisesRegex(
            PackageError, 'build failed'
        ):
            build_release(self.root, output, [])

        self.assertFalse(output.exists())

    def test_sdist_extraction_strips_the_versioned_root_directory(self):
        sdist = self.root / 'pyrs_mqtt-0.1.0.tar.gz'
        with tarfile.open(sdist, 'w:gz') as archive:
            file_path = self.root / 'Cargo.toml'
            file_path.write_text('[workspace]\n', encoding='utf-8')
            archive.add(file_path, 'pyrs_mqtt-0.1.0/Cargo.toml')
        extracted = self.root / 'extracted'
        extracted.mkdir()

        _copy_python_sources(sdist, extracted)

        self.assertEqual((extracted / 'Cargo.toml').read_text(encoding='utf-8'), '[workspace]\n')
        self.assertFalse((extracted / 'pyrs_mqtt-0.1.0').exists())


if __name__ == '__main__':
    unittest.main()
