import io
import stat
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
from release_build import _copy_python_sources, _stage_for, _verify_cli_archive, build_shared
from release_packaging import PackageError
from release_validation import create_cli_archive, verify_python_artifacts


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def sdist(self, names):
        path = self.root / 'pyrs_mqtt-0.1.0.tar.gz'
        with tarfile.open(path, 'w:gz') as archive:
            for name in names:
                member = tarfile.TarInfo(f'pyrs_mqtt-0.1.0/{name}')
                member.size = 4
                archive.addfile(member, io.BytesIO(b'data'))
        return path

    def test_sdist_extraction_rejects_windows_paths_and_duplicate_members(self):
        cases = [('C:/escaped',), ('file', './file'), ('File', 'file'), ('file', 'file')]
        for index, names in enumerate(cases):
            with self.subTest(names=names):
                destination = self.root / f'extracted-{index}'
                destination.mkdir()
                with self.assertRaisesRegex(PackageError, 'unsafe|duplicate'):
                    _copy_python_sources(self.sdist(names), destination)
                self.assertEqual(list(destination.iterdir()), [])

    def test_sdist_validation_rejects_unsafe_members_before_external_checks(self):
        required = ['Cargo.toml', 'Cargo.lock', 'crates/mqtt-py/Cargo.toml', 'crates/mqtt-py/src/lib.rs']
        sdist = self.sdist(required + ['../outside'])
        with patch('release_validation.subprocess.run', return_value=subprocess.CompletedProcess([], 0, '', '')) as run:
            with self.assertRaisesRegex(PackageError, 'unsafe'):
                verify_python_artifacts(self.root, '0.1.0', sdist, [], [])
            run.assert_not_called()

    def test_unix_archive_preserves_executable_binary_and_plain_documents(self):
        stage = self.root / 'stage'
        stage.mkdir()
        for name in ('mqtt', 'README.md', 'LICENSE', 'CHANGELOG.md'):
            (stage / name).write_bytes(b'data')
        result = subprocess.CompletedProcess([], 0, 'mqtt 0.1.0\n', '')
        with patch('release_validation.subprocess.run', return_value=result):
            path = create_cli_archive(stage, self.root / 'dist', '0.1.0', 'x86_64-unknown-linux-gnu')
        with tarfile.open(path, 'r:gz') as archive:
            modes = {Path(member.name).name: member.mode for member in archive.getmembers()}
        self.assertEqual(modes, {'mqtt': 0o755, 'README.md': 0o644, 'LICENSE': 0o644, 'CHANGELOG.md': 0o644})
        _verify_cli_archive(path, '0.1.0')

    def test_cli_verification_rejects_nonexecutable_tar_binary(self):
        path = self.root / 'mqtt-0.1.0-x86_64-unknown-linux-gnu.tar.gz'
        with tarfile.open(path, 'w:gz') as archive:
            for name in ('mqtt', 'README.md', 'LICENSE', 'CHANGELOG.md'):
                member = tarfile.TarInfo(f'mqtt-0.1.0-x86_64-unknown-linux-gnu/{name}')
                member.mode = 0o644
                archive.addfile(member)
        with self.assertRaisesRegex(PackageError, 'executable'):
            _verify_cli_archive(path, '0.1.0')

    def test_cli_verification_rejects_zip_symlink(self):
        path = self.root / 'mqtt-0.1.0-x86_64-pc-windows-msvc.zip'
        with zipfile.ZipFile(path, 'w') as archive:
            for name in ('mqtt.exe', 'README.md', 'LICENSE', 'CHANGELOG.md'):
                member = zipfile.ZipInfo(f'mqtt-0.1.0-x86_64-pc-windows-msvc/{name}')
                member.create_system = 3
                member.external_attr = (stat.S_IFLNK | 0o777) << 16
                archive.writestr(member, b'outside')
        with self.assertRaisesRegex(PackageError, 'non-file'):
            _verify_cli_archive(path, '0.1.0')

    def test_sdist_extraction_rejects_existing_symlink_escape(self):
        destination = self.root / 'extract'
        destination.mkdir()
        outside = self.root / 'outside'
        outside.mkdir()
        try:
            (destination / 'linked').symlink_to(outside, target_is_directory=True)
        except OSError as error:
            self.skipTest(f'symlinks unavailable: {error}')
        with self.assertRaisesRegex(PackageError, 'unsafe'):
            _copy_python_sources(self.sdist(['linked/file']), destination)
        self.assertEqual(list(outside.iterdir()), [])

    def test_all_build_entrypoints_reject_output_symlinks(self):
        for action in ('stage', 'shared', 'build'):
            with self.subTest(action=action):
                actual = self.root / f'actual-{action}'
                actual.mkdir()
                output = self.root / f'output-{action}'
                try:
                    output.symlink_to(actual, target_is_directory=True)
                except OSError as error:
                    self.skipTest(f'symlinks unavailable: {error}')
                with patch('release_build.workspace_version', return_value='0.1.0'), self.assertRaisesRegex(
                    PackageError, 'output.*(directory|symlink)'
                ):
                    if action == 'stage':
                        with _stage_for(output) as stage:
                            (stage / 'unwanted').write_bytes(b'data')
                    elif action == 'shared':
                        build_shared(self.root, output)
                    else:
                        build_release(self.root, output, [])
                self.assertEqual(list(actual.iterdir()), [])


if __name__ == '__main__':
    unittest.main()
