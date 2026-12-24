import hashlib
import json
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from release_packaging import (
    Artifact,
    PackageError,
    build_manifest,
    ensure_empty_output,
    verify_manifest,
    verify_sha256sums,
    write_manifest,
    write_sha256sums,
)


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.crate = self.directory / 'rs-mqtt-codec-0.1.0.crate'
        self.wheel = self.directory / 'pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl'
        self.crate.write_bytes(b'crate payload')
        self.wheel.write_bytes(b'wheel payload')

    def artifact(self, path, kind, target):
        return Artifact(
            filename=path.name,
            kind=kind,
            target=target,
            version='0.1.0',
            size=path.stat().st_size,
            sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        )

    def write_valid_indexes(self):
        manifest = build_manifest(
            [self.artifact(self.wheel, 'wheel', 'win_amd64'), self.artifact(self.crate, 'crate', 'source')], '0.1.0'
        )
        write_manifest(self.directory / 'release-manifest.json', manifest)
        write_sha256sums(self.directory, [self.crate.name, self.wheel.name, 'release-manifest.json'])

    def test_manifest_and_hashes_are_sorted_and_cover_artifacts_and_manifest(self):
        self.write_valid_indexes()

        manifest = json.loads((self.directory / 'release-manifest.json').read_text(encoding='utf-8'))
        checksum_lines = (self.directory / 'SHA256SUMS').read_text(encoding='ascii').splitlines()

        self.assertEqual(manifest['schema_version'], 1)
        self.assertEqual(manifest['version'], '0.1.0')
        self.assertEqual(
            [item['filename'] for item in manifest['artifacts']],
            ['pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl', 'rs-mqtt-codec-0.1.0.crate'],
        )
        self.assertEqual(
            [line.split('  ', 1)[1] for line in checksum_lines],
            ['pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl', 'release-manifest.json', 'rs-mqtt-codec-0.1.0.crate'],
        )
        self.assertTrue(verify_manifest(self.directory))
        self.assertTrue(verify_sha256sums(self.directory))

    def test_manifest_detects_modified_artifact(self):
        self.write_valid_indexes()
        self.wheel.write_bytes(b'tampered wheel')

        with self.assertRaisesRegex(PackageError, self.wheel.name):
            verify_manifest(self.directory)

    def test_manifest_rejects_unlisted_file(self):
        self.write_valid_indexes()
        extra = self.directory / 'unexpected.tmp'
        extra.write_bytes(b'old output')

        with self.assertRaisesRegex(PackageError, extra.name):
            verify_manifest(self.directory)

    def test_manifest_tolerates_signature_adjuncts(self):
        self.write_valid_indexes()
        # ``<file>.sig`` adjuncts sit beside the signed files; they must not be
        # rejected as unlisted files by the strict manifest file-set check.
        (self.directory / 'SHA256SUMS.sig').write_text('{}', encoding='utf-8')
        (self.directory / 'release-manifest.json.sig').write_text('{}', encoding='utf-8')

        self.assertTrue(verify_manifest(self.directory))
        self.assertTrue(verify_sha256sums(self.directory))

    def test_manifest_rejects_path_bearing_artifact_name(self):
        self.write_valid_indexes()
        manifest_path = self.directory / 'release-manifest.json'
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        manifest['artifacts'][0]['filename'] = '../outside.whl'
        manifest_path.write_text(json.dumps(manifest), encoding='utf-8')

        with self.assertRaisesRegex(PackageError, 'invalid artifact filename'):
            verify_manifest(self.directory)

    def test_manifest_rejects_boolean_schema_version(self):
        self.write_valid_indexes()
        manifest_path = self.directory / 'release-manifest.json'
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        manifest['schema_version'] = True
        manifest_path.write_text(json.dumps(manifest), encoding='utf-8')

        with self.assertRaisesRegex(PackageError, 'unsupported schema'):
            verify_manifest(self.directory)

    def test_manifest_rejects_line_break_in_artifact_filename(self):
        artifact = Artifact(
            filename='artifact.whl\n' + ('0' * 64) + '  release-manifest.json',
            kind='wheel',
            target='win_amd64',
            version='0.1.0',
            size=1,
            sha256='0' * 64,
        )

        with self.assertRaisesRegex(PackageError, 'invalid artifact filename'):
            build_manifest([artifact], '0.1.0')

    def test_manifest_rejects_non_string_artifact_kind(self):
        self.write_valid_indexes()
        manifest_path = self.directory / 'release-manifest.json'
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        manifest['artifacts'][0]['kind'] = []
        manifest_path.write_text(json.dumps(manifest), encoding='utf-8')

        with self.assertRaisesRegex(PackageError, 'unknown artifact kind'):
            verify_manifest(self.directory)

    def test_checksum_detects_modified_manifest(self):
        self.write_valid_indexes()
        manifest_path = self.directory / 'release-manifest.json'
        manifest_path.write_text('{}\n', encoding='utf-8')

        with self.assertRaisesRegex(PackageError, 'release-manifest.json'):
            verify_sha256sums(self.directory)

    def test_manifest_rejects_semantically_inconsistent_records(self):
        mutations = [('kind', 'crate'), ('target', 'source'), ('target', 'arbitrary-platform')]
        for field, value in mutations:
            with self.subTest(field=field, value=value):
                self.write_valid_indexes()
                path = self.directory / 'release-manifest.json'
                manifest = json.loads(path.read_text(encoding='utf-8'))
                manifest['artifacts'][0][field] = value
                path.write_text(json.dumps(manifest), encoding='utf-8')
                with self.assertRaisesRegex(PackageError, 'filename|target|ABI'):
                    verify_manifest(self.directory)

    def test_manifest_build_rejects_wrong_filename_versions_and_abis(self):
        artifact = self.artifact(self.wheel, 'wheel', 'win_amd64')
        for filename in ('pyrs_mqtt-0.2.0-cp39-abi3-win_amd64.whl', 'pyrs_mqtt-0.1.0-cp39-cp39-win_amd64.whl'):
            with self.subTest(filename=filename), self.assertRaisesRegex(PackageError, 'filename'):
                build_manifest([replace(artifact, filename=filename)], '0.1.0')

    def test_checksum_rejects_path_components(self):
        self.write_valid_indexes()
        (self.directory / 'SHA256SUMS').write_text(f'{"0" * 64}  ../release-manifest.json\n', encoding='ascii')

        with self.assertRaisesRegex(PackageError, 'SHA256SUMS'):
            verify_sha256sums(self.directory)

    def test_nonempty_output_is_rejected_without_removing_existing_files(self):
        sentinel = self.directory / 'keep.me'
        sentinel.write_bytes(b'preserve')

        with self.assertRaisesRegex(PackageError, 'non-empty'):
            ensure_empty_output(self.directory)

        self.assertEqual(sentinel.read_bytes(), b'preserve')


if __name__ == '__main__':
    unittest.main()
