"""Reject incomplete localization distributions before installation."""

import io
import subprocess
import sys
import tarfile
import tempfile
import unittest
import warnings
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from i18n.artifacts import load_resources, verify_archive, verify_wheel

SCRIPT = Path(__file__).resolve().parents[1] / 'verify_i18n_artifacts.py'


class ArtifactTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.resources = {}
        for language in ('en', 'zh-CN'):
            for name in ('common', 'cli', 'python'):
                relative = f'locales/{language}/{name}.ftl'
                content = f'{name}-probe = {language} {name}\n'.encode()
                path = self.root / 'crates/mqtt-i18n' / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
                self.resources[relative] = content

    def archive(self, name, files):
        path = self.root / name
        with tarfile.open(path, 'w:gz') as archive:
            for relative, content in files.items():
                entry = tarfile.TarInfo(relative)
                entry.size = len(content)
                archive.addfile(entry, io.BytesIO(content))
        return path

    def wheel(self, payload):
        path = self.root / 'test.whl'
        with zipfile.ZipFile(path, 'w') as archive:
            archive.writestr('pyrs_mqtt/pyrs_mqtt.pyd', payload)
            archive.writestr('pyrs_mqtt/__init__.pyi', b'')
            archive.writestr('pyrs_mqtt/py.typed', b'')
        return path

    def run_check(self, *arguments):
        return subprocess.run(
            [sys.executable, str(SCRIPT), '--root', str(self.root), *map(str, arguments)],
            capture_output=True,
            text=True,
            encoding='utf-8',
        )

    def test_shared_artifact_helpers_load_and_verify_complete_inputs(self):
        resources = load_resources(self.root)
        crate = self.archive('shared.crate', {f'pkg/{p}': v for p, v in self.resources.items()})
        sdist = self.archive(
            'shared.tar.gz',
            {
                **{f'pkg/crates/mqtt-i18n/{p}': v for p, v in self.resources.items()},
                'pkg/crates/mqtt-i18n/Cargo.toml': b'[package]\n',
                'pkg/crates/mqtt-i18n/build.rs': b'fn main() {}',
            },
        )
        wheel = self.wheel(b'\0'.join(self.resources.values()))

        self.assertEqual(resources, self.resources)
        verify_archive(crate, resources)
        verify_archive(sdist, resources, sdist=True)
        verify_wheel(wheel, resources)

    def test_complete_crate_sdist_and_embedded_wheel_are_accepted(self):
        crate = self.archive('test.crate', {f'rs-mqtt-i18n-0.1.0/{p}': v for p, v in self.resources.items()})
        sdist = self.archive(
            'test.tar.gz',
            {
                **{f'pyrs_mqtt-0.1.0/crates/mqtt-i18n/{p}': v for p, v in self.resources.items()},
                'pyrs_mqtt-0.1.0/crates/mqtt-i18n/Cargo.toml': b'[package]\n',
                'pyrs_mqtt-0.1.0/crates/mqtt-i18n/build.rs': b'fn main() {}',
            },
        )
        wheel = self.wheel(b'\0'.join(self.resources.values()))
        result = self.run_check('--crate', crate, '--sdist', sdist, '--wheel', wheel)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, 'All six catalogs match the sources in the supplied localization artifacts.\n')
        self.assertEqual(result.stderr, '')

    def test_missing_source_catalog_is_reported_before_archive_errors(self):
        missing = self.root / 'crates/mqtt-i18n/locales/zh-CN/python.ftl'
        missing.unlink()
        invalid = self.root / 'invalid.crate'
        invalid.write_bytes(b'not a tar archive')

        result = self.run_check('--crate', invalid)

        self.assertNotEqual(result.returncode, 0)
        self.assertIn(missing.name, result.stderr)
        self.assertNotIn('not a gzip file', result.stderr)

    def test_empty_source_catalog_is_reported_before_archive_errors(self):
        empty = self.root / 'crates/mqtt-i18n/locales/en/common.ftl'
        empty.write_bytes(b' \n')
        invalid = self.root / 'invalid.crate'
        invalid.write_bytes(b'not a tar archive')

        result = self.run_check('--crate', invalid)

        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr, 'source catalogs must not be empty\n')

    def test_missing_artifact_arguments_keep_argparse_contract(self):
        result = self.run_check()

        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, '')
        self.assertIn('provide --crate, --sdist, and/or --wheel', result.stderr)

    def test_missing_chinese_crate_catalog_is_rejected(self):
        files = {f'rs-mqtt-i18n-0.1.0/{p}': v for p, v in self.resources.items() if p != 'locales/zh-CN/python.ftl'}
        crate = self.archive('test.crate', files)
        result = self.run_check('--crate', crate)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, '')
        self.assertEqual(result.stderr, f'{crate}: missing locales/zh-CN/python.ftl\n')

    def test_sdist_missing_build_script_is_rejected(self):
        files = {f'pyrs_mqtt-0.1.0/crates/mqtt-i18n/{p}': v for p, v in self.resources.items()}
        files['pyrs_mqtt-0.1.0/crates/mqtt-i18n/Cargo.toml'] = b'[package]\n'
        result = self.run_check('--sdist', self.archive('test.tar.gz', files))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('build.rs', result.stderr)

    def test_wheel_missing_one_embedded_catalog_is_rejected(self):
        wheel = self.wheel(b'\0'.join(v for p, v in self.resources.items() if p != 'locales/zh-CN/python.ftl'))
        result = self.run_check('--wheel', wheel)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('locales/zh-CN/python.ftl', result.stderr)

    def test_wheel_stub_must_be_inside_extension_package(self):
        path = self.root / 'misplaced-stub.whl'
        with zipfile.ZipFile(path, 'w') as archive:
            archive.writestr('pyrs_mqtt/pyrs_mqtt.pyd', b'\0'.join(self.resources.values()))
            archive.writestr('crates/mqtt-py/pyrs_mqtt.pyi', b'')
            archive.writestr('pyrs_mqtt/py.typed', b'')
        result = self.run_check('--wheel', path)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('pyrs_mqtt/__init__.pyi', result.stderr)

    def test_wheel_marker_must_be_inside_extension_package(self):
        path = self.root / 'misplaced-marker.whl'
        with zipfile.ZipFile(path, 'w') as archive:
            archive.writestr('pyrs_mqtt/pyrs_mqtt.pyd', b'\0'.join(self.resources.values()))
            archive.writestr('pyrs_mqtt/__init__.pyi', b'')
            archive.writestr('crates/mqtt-py/py.typed', b'')
        result = self.run_check('--wheel', path)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('pyrs_mqtt/py.typed', result.stderr)

    def test_wheel_duplicate_stub_is_rejected(self):
        path = self.root / 'duplicate-stub.whl'
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', UserWarning)
            with zipfile.ZipFile(path, 'w') as archive:
                archive.writestr('pyrs_mqtt/pyrs_mqtt.pyd', b'\0'.join(self.resources.values()))
                archive.writestr('pyrs_mqtt/__init__.pyi', b'')
                archive.writestr('pyrs_mqtt/__init__.pyi', b'')
                archive.writestr('pyrs_mqtt/py.typed', b'')
        result = self.run_check('--wheel', path)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('pyrs_mqtt/__init__.pyi', result.stderr)

    def test_wheel_duplicate_marker_is_rejected(self):
        path = self.root / 'duplicate-marker.whl'
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', UserWarning)
            with zipfile.ZipFile(path, 'w') as archive:
                archive.writestr('pyrs_mqtt/pyrs_mqtt.pyd', b'\0'.join(self.resources.values()))
                archive.writestr('pyrs_mqtt/__init__.pyi', b'')
                archive.writestr('pyrs_mqtt/py.typed', b'')
                archive.writestr('pyrs_mqtt/py.typed', b'')
        result = self.run_check('--wheel', path)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('pyrs_mqtt/py.typed', result.stderr)

    def test_stale_packaged_catalog_is_rejected(self):
        files = {f'rs-mqtt-i18n-0.1.0/{p}': v for p, v in self.resources.items()}
        files['rs-mqtt-i18n-0.1.0/locales/en/common.ftl'] = b'old = Old catalog\n'
        result = self.run_check('--crate', self.archive('test.crate', files))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('locales/en/common.ftl', result.stderr)


if __name__ == '__main__':
    unittest.main()
